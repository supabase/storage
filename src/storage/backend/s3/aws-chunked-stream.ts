import { errorMonitor } from 'node:events'
import { Readable } from 'node:stream'
import {
  createBufferedReadable,
  getAwsChunkedEncodingStream as defaultGetAwsChunkedEncodingStream,
} from '@smithy/core/serde'
import type {
  Checksum,
  Encoder,
  GetAwsChunkedEncodingStream,
  GetAwsChunkedEncodingStreamOptions,
  Hash,
} from '@smithy/types'

// S3 requires non-final chunks to be at least 8 KiB.
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
export const S3_AWS_CHUNKED_MIN_CHUNK_SIZE = 32 * 1024

const CRLF = Buffer.from('\r\n')

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value))
}

function toBuffer(chunk: unknown): Buffer {
  if (Buffer.isBuffer(chunk)) {
    return chunk
  }
  if (ArrayBuffer.isView(chunk)) {
    return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
  }
  if (typeof chunk === 'string') {
    return Buffer.from(chunk, 'utf8')
  }
  if (chunk instanceof ArrayBuffer) {
    return Buffer.from(chunk)
  }
  throw new TypeError(`Unsupported stream chunk type for aws-chunked encoding: ${typeof chunk}`)
}

type Destination = NodeJS.WritableStream & {
  closed?: boolean
  destroyed?: boolean
  destroy?: (err?: Error) => void
}

function destroyDestination(dest: Destination, error: Error): void {
  if (!dest.destroyed) dest.destroy?.(error)
}

/**
 * Coalesce small chunks and compute the checksum in one pass so downstream
 * demand controls how much of the upload we read.
 */
class AwsChunkedEncodingStream extends Readable {
  private readonly checksum?: { hash: Checksum | Hash; encode: Encoder; name: string }

  private pendingChunks: Buffer[] = []
  private pendingBytes = 0
  private attached = false
  private phase: 'reading' | 'finishing' | 'ended' | 'failed' = 'reading'
  private failureError?: Error
  private readonly pipedDestinations = new Map<Destination, () => void>()

  constructor(
    private readonly upstream: Readable,
    options: GetAwsChunkedEncodingStreamOptions
  ) {
    super({ highWaterMark: S3_AWS_CHUNKED_MIN_CHUNK_SIZE })

    const { base64Encoder, checksumAlgorithmFn, checksumLocationName, streamHasher } = options
    if (base64Encoder && checksumAlgorithmFn && checksumLocationName && streamHasher) {
      this.checksum = {
        hash: new checksumAlgorithmFn(),
        encode: base64Encoder,
        name: checksumLocationName,
      }
    }

    if (upstream.errored) {
      this.fail(toError(upstream.errored))
    } else if (upstream.destroyed && !upstream.readableEnded) {
      this.fail(new Error('Premature close'))
    } else {
      upstream.on('error', this.onUpstreamError)
      upstream.once('close', this.onUpstreamClose)
    }
  }

  private get stopped(): boolean {
    return this.destroyed || this.phase === 'failed' || this.phase === 'ended'
  }

  override pipe<T extends Destination>(destination: T, options?: { end?: boolean }): T {
    if (this.failureError) {
      destroyDestination(destination, this.failureError)
      if (!this.destroyed) {
        this.destroy(this.listenerCount('error') > 0 ? this.failureError : undefined)
      }
      return destination
    }

    if (destination.closed || destination.destroyed) {
      this.stopIfUnpiped()
      return destination
    }

    if (!this.pipedDestinations.has(destination)) {
      const onDestAbort = () => {
        this.detachDestination(destination)
        this.stopIfUnpiped()
      }
      this.pipedDestinations.set(destination, onDestAbort)
      // Observe errors before pipe() unpipes the destination, without handling the error for it.
      destination.once(errorMonitor, onDestAbort)
      destination.once('close', onDestAbort)
      destination.once('finish', onDestAbort)
    }

    return super.pipe(destination, options)
  }

  override unpipe(destination?: NodeJS.WritableStream): this {
    if (destination) {
      this.detachDestination(destination)
    } else {
      this.detachAllDestinations()
    }
    return super.unpipe(destination)
  }

  override _read(): void {
    if (this.failureError) {
      if (!this.destroyed) {
        this.destroy(this.failureError)
      }
      return
    }
    if (this.destroyed || this.phase !== 'reading') {
      return
    }
    if (!this.attached) {
      this.attached = true
      if (this.upstream.readableEnded) {
        void this.finish()
        return
      }
      this.upstream.once('end', this.onUpstreamEnd)
      this.upstream.on('data', this.onUpstreamData)
    }
    if (this.upstream.isPaused()) {
      this.upstream.resume()
    }
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.cleanupUpstream()
    this.clearPending()
    this.detachAllDestinations()
    callback(error)
  }

  private readonly onUpstreamData = (rawChunk: unknown): void => {
    if (this.destroyed || this.phase !== 'reading') {
      return
    }

    let chunk: Buffer
    try {
      chunk = toBuffer(rawChunk)
      if (chunk.byteLength === 0) {
        return
      }
      this.checksum?.hash.update(chunk)
    } catch (err) {
      this.fail(toError(err))
      return
    }

    if (this.pendingBytes === 0 && chunk.byteLength >= S3_AWS_CHUNKED_MIN_CHUNK_SIZE) {
      this.pushAwsChunk(chunk)
      return
    }

    // Copy only enough to fill the pending chunk if the rest can go out on its own.
    const needed = S3_AWS_CHUNKED_MIN_CHUNK_SIZE - this.pendingBytes
    if (chunk.byteLength - needed >= S3_AWS_CHUNKED_MIN_CHUNK_SIZE) {
      this.pendingChunks.push(chunk.subarray(0, needed))
      this.pendingBytes = S3_AWS_CHUNKED_MIN_CHUNK_SIZE
      this.flushPending()
      if (!this.stopped) {
        this.pushAwsChunk(chunk.subarray(needed))
      }
      return
    }

    this.pendingChunks.push(chunk)
    this.pendingBytes += chunk.byteLength

    if (this.pendingBytes >= S3_AWS_CHUNKED_MIN_CHUNK_SIZE) {
      this.flushPending()
    }
  }

  private readonly onUpstreamEnd = (): void => {
    void this.finish()
  }

  private readonly onUpstreamError = (err: Error): void => {
    this.fail(toError(err))
  }

  private readonly onUpstreamClose = (): void => {
    if (this.destroyed || this.phase !== 'reading' || this.upstream.readableEnded) {
      return
    }
    this.fail(toError(this.upstream.errored ?? new Error('Premature close')))
  }

  private flushPending(): void {
    const chunk =
      this.pendingChunks.length === 1
        ? this.pendingChunks[0]
        : Buffer.concat(this.pendingChunks, this.pendingBytes)
    this.clearPending()
    this.pushAwsChunk(chunk)
  }

  private pushAwsChunk(chunk: Buffer): void {
    this.push(`${chunk.byteLength.toString(16)}\r\n`)
    if (this.stopped) {
      return
    }
    this.push(chunk)
    if (this.stopped) {
      return
    }
    const canPushMore = this.push(CRLF)
    if (this.phase === 'reading' && (!canPushMore || this.isPaused())) {
      this.upstream.pause()
    }
  }

  private async finish(): Promise<void> {
    if (this.destroyed || this.phase !== 'reading') {
      return
    }
    this.phase = 'finishing'
    this.cleanupUpstream()

    if (this.pendingBytes > 0) {
      this.flushPending()
      if (this.stopped) {
        return
      }
    }

    let trailer: string
    if (this.checksum) {
      const { hash, encode, name } = this.checksum
      try {
        const digest = await hash.digest()
        if (this.stopped) {
          return
        }
        trailer = `0\r\n${name}:${encode(digest)}\r\n\r\n`
      } catch (err) {
        this.fail(toError(err))
        return
      }
    } else {
      trailer = '0\r\n\r\n'
    }

    this.push(trailer)
    if (this.stopped) {
      return
    }
    this.phase = 'ended'
    this.detachAllDestinations()
    this.push(null)
  }

  private fail(error: Error): void {
    if (this.stopped) {
      return
    }
    this.phase = 'failed'
    this.failureError = error
    this.cleanupUpstream()
    this.clearPending()

    const destinations = [...this.pipedDestinations.keys()]
    this.detachAllDestinations()
    for (const dest of destinations) {
      destroyDestination(dest, error)
    }

    if (this.listenerCount('error') > 0) {
      this.destroy(error)
    } else if (destinations.length > 0) {
      // Request teardown already received the error,
      // destroy quietly without an unhandled event.
      this.destroy()
    }
  }

  private cleanupUpstream(): void {
    if (this.attached) {
      this.upstream.off('data', this.onUpstreamData)
      this.upstream.off('end', this.onUpstreamEnd)
      if (!this.upstream.readableEnded && !this.upstream.destroyed) {
        this.upstream.pause()
      }
      this.attached = false
    }
    this.upstream.off('error', this.onUpstreamError)
    this.upstream.off('close', this.onUpstreamClose)
  }

  private clearPending(): void {
    this.pendingChunks = []
    this.pendingBytes = 0
  }

  private stopIfUnpiped(): void {
    if (!this.stopped && this.pipedDestinations.size === 0) {
      this.destroy()
    }
  }

  private detachDestination(dest: Destination): void {
    const onAbort = this.pipedDestinations.get(dest)
    if (onAbort) {
      this.pipedDestinations.delete(dest)
      dest.off('close', onAbort)
      dest.off('finish', onAbort)
      dest.off(errorMonitor, onAbort)
    }
  }

  private detachAllDestinations(): void {
    for (const dest of this.pipedDestinations.keys()) {
      this.detachDestination(dest)
    }
  }
}

export const getAwsChunkedEncodingStream: GetAwsChunkedEncodingStream = (
  stream: Readable | ReadableStream,
  options: GetAwsChunkedEncodingStreamOptions
) => {
  if (stream instanceof Readable) {
    return new AwsChunkedEncodingStream(stream, options)
  }
  // Smithy Web Streams implementation already pulls on demand.
  const buffered =
    stream instanceof ReadableStream
      ? createBufferedReadable(stream, S3_AWS_CHUNKED_MIN_CHUNK_SIZE)
      : stream
  return defaultGetAwsChunkedEncodingStream(buffered, options)
}
