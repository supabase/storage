import { createHash } from 'node:crypto'
import { errorMonitor, once } from 'node:events'
import { PassThrough, Readable, Writable } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { pipeline } from 'node:stream/promises'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { crc32 } from 'node:zlib'
import { Crc32, Crc32c, Crc64Nvme } from '@aws-sdk/checksums/crc'
import { readableStreamHasher } from '@smithy/core/checksum'
import { calculateBodyLength, Hash, toBase64 } from '@smithy/core/serde'
import type { GetAwsChunkedEncodingStreamOptions } from '@smithy/types'
import { vi } from 'vitest'
import { getAwsChunkedEncodingStream, S3_AWS_CHUNKED_MIN_CHUNK_SIZE } from './aws-chunked-stream'

function parseAwsChunkedBody(raw: Buffer) {
  const chunkSizes: number[] = []
  const payload: Buffer[] = []
  const trailers: Record<string, string> = {}
  let offset = 0

  function readLine() {
    const end = raw.indexOf('\r\n', offset)
    if (end === -1) throw new Error(`Missing CRLF at offset ${offset}`)
    const line = raw.subarray(offset, end).toString('ascii')
    offset = end + 2
    return line
  }

  while (true) {
    const hex = readLine()
    if (!/^[\da-f]+$/i.test(hex)) throw new Error(`Invalid chunk size: ${hex}`)
    const size = Number.parseInt(hex, 16)
    if (size === 0) break

    chunkSizes.push(size)
    payload.push(raw.subarray(offset, offset + size))
    offset += size
    if (readLine() !== '') throw new Error('Missing CRLF after chunk payload')
  }

  for (let line = readLine(); line !== ''; line = readLine()) {
    const sep = line.indexOf(':')
    if (sep <= 0) throw new Error('Invalid checksum trailer')
    trailers[line.slice(0, sep)] = line.slice(sep + 1)
  }
  if (offset !== raw.length) throw new Error('Unexpected bytes after trailer section')
  return { chunkSizes, payload: Buffer.concat(payload), trailers }
}

const crc32Options: GetAwsChunkedEncodingStreamOptions = {
  base64Encoder: toBase64,
  bodyLengthChecker: calculateBodyLength,
  checksumAlgorithmFn: Crc32,
  checksumLocationName: 'x-amz-checksum-crc32',
  streamHasher: readableStreamHasher,
}

function encodeCrc32(upstream: Readable): Readable {
  return getAwsChunkedEncodingStream(upstream, crc32Options)
}

function checkCrc32Body(wire: Buffer, expected: Buffer) {
  const { chunkSizes, payload, trailers } = parseAwsChunkedBody(wire)
  expect(payload).toEqual(expected)
  const checksum = Buffer.alloc(4)
  checksum.writeUInt32BE(crc32(expected))
  expect(trailers).toEqual({ 'x-amz-checksum-crc32': checksum.toString('base64') })
  for (const size of chunkSizes.slice(0, -1)) {
    expect(size).toBeGreaterThanOrEqual(S3_AWS_CHUNKED_MIN_CHUNK_SIZE)
  }
  return chunkSizes
}

describe('getAwsChunkedEncodingStream', () => {
  describe('backpressure', () => {
    test('does not consume upstream before a consumer reads', async () => {
      let readCalls = 0
      const upstream = new Readable({
        read() {
          readCalls++
          this.push(Buffer.alloc(64 * 1024, 0x61))
        },
      })

      const encoded = encodeCrc32(upstream)

      await nextTurn()
      expect(readCalls).toBe(0)
      expect(upstream.readableFlowing).toBeNull()

      encoded.destroy()
      upstream.destroy()
    })

    test.each([64, 1])(
      'bounds reads while the consumer is paused with %i KiB chunks',
      async (kib) => {
        const upstreamChunkSize = kib * 1024
        const totalSize = 32 * 1024 * 1024
        let produced = 0

        const upstream = new Readable({
          highWaterMark: 64 * 1024,
          read() {
            if (produced >= totalSize) {
              this.push(null)
              return
            }
            const next = Math.min(upstreamChunkSize, totalSize - produced)
            produced += next
            this.push(Buffer.alloc(next, 0x42))
          },
        })

        const pausedSink = new Writable({
          highWaterMark: 64 * 1024,
          write(_chunk, _enc, _cb) {
            // Hold the write open to simulate a stalled socket.
          },
        })

        const encoded = encodeCrc32(upstream)
        encoded.pipe(pausedSink)

        await nextTurn()

        expect(produced).toBeGreaterThan(0)
        expect(produced).toBeLessThan(512 * 1024)

        encoded.destroy()
        pausedSink.destroy()
        upstream.destroy()
      }
    )

    test('streams a full payload under a slow consumer with bounded in-flight bytes', async () => {
      const totalSize = 256 * 1024
      const inputChunkSize = 2 * 1024
      let produced = 0
      let consumedWireBytes = 0
      let maxInFlight = 0
      const expectedParts: Buffer[] = []

      const upstream = new Readable({
        highWaterMark: 16 * 1024,
        read() {
          if (produced >= totalSize) {
            this.push(null)
            return
          }
          const next = Math.min(inputChunkSize, totalSize - produced)
          const chunk = Buffer.alloc(next, (produced / inputChunkSize) & 0xff)
          produced += next
          expectedParts.push(chunk)
          this.push(chunk)
        },
      })

      const rawChunks: Buffer[] = []
      const slowSink = new Writable({
        highWaterMark: 32 * 1024,
        write(chunk: Buffer, _enc, cb) {
          rawChunks.push(chunk)
          consumedWireBytes += chunk.byteLength
          maxInFlight = Math.max(maxInFlight, produced - consumedWireBytes)
          setTimeout(cb, 2)
        },
      })

      const encoded = encodeCrc32(upstream)
      await pipeline(encoded, slowSink)

      const expected = Buffer.concat(expectedParts)
      checkCrc32Body(Buffer.concat(rawChunks), expected)
      expect(maxInFlight).toBeLessThan(128 * 1024)
    })

    test('supports paused-mode readable/read consumption and pre-paused upstream', async () => {
      const chunks = Array.from({ length: 40 }, (_, i) => Buffer.alloc(2 * 1024, i & 0xff))
      const upstream = Readable.from(chunks)
      upstream.pause()
      expect(upstream.readableFlowing).toBe(false)

      const encoded = encodeCrc32(upstream)

      const rawChunks: Buffer[] = []
      await new Promise<void>((resolve, reject) => {
        encoded.on('readable', () => {
          let chunk: Buffer | null = encoded.read() as Buffer | null
          while (chunk !== null) {
            rawChunks.push(chunk)
            chunk = encoded.read() as Buffer | null
          }
        })
        encoded.once('end', resolve)
        encoded.once('error', reject)
      })

      const expected = Buffer.concat(chunks)
      checkCrc32Body(Buffer.concat(rawChunks), expected)
    })
  })

  describe('chunk coalescing and checksum framing', () => {
    test('coalesces 1 KiB writes and flushes the short final chunk', async () => {
      const inputChunks = Array.from({ length: 100 }, (_, i) => Buffer.alloc(1024, i & 0xff))
      const expected = Buffer.concat(inputChunks)

      const encoded = encodeCrc32(Readable.from(inputChunks))
      const sizes = checkCrc32Body(await buffer(encoded), expected)
      expect(sizes).toEqual([32 * 1024, 32 * 1024, 32 * 1024, 4 * 1024])
    })

    test('handles mixed small, empty, and large chunks without violating minimum chunk size', async () => {
      const inputChunks = [
        Buffer.alloc(0),
        Buffer.alloc(100, 0x11),
        Buffer.alloc(0),
        Buffer.alloc(4 * 1024, 0x22),
        Buffer.alloc(96 * 1024, 0x33),
        Buffer.alloc(64 * 1024, 0x44),
        Buffer.alloc(500, 0x55),
        Buffer.alloc(40 * 1024, 0x66),
        Buffer.alloc(10, 0x77),
      ]
      const expected = Buffer.concat(inputChunks)

      const encoded = encodeCrc32(Readable.from(inputChunks))
      const sizes = checkCrc32Body(await buffer(encoded), expected)
      expect(sizes).toEqual([32 * 1024, 68 * 1024 + 100, 64 * 1024, 40 * 1024 + 500, 10])
    })

    test('handles empty streams (fresh and already ended)', async () => {
      const empty = Readable.from([])
      const alreadyEnded = Readable.from([])
      await buffer(alreadyEnded)
      for (const upstream of [empty, alreadyEnded]) {
        const sizes = checkCrc32Body(await buffer(encodeCrc32(upstream)), Buffer.alloc(0))
        expect(sizes).toEqual([])
      }
    })

    test('normalizes UTF-8 strings, Uint8Array slices, and Buffers identically', async () => {
      const backing = new Uint8Array([9, 10, 11, 12, 13, 14])
      const slice = backing.subarray(1, 5)
      const upstream = Readable.from(['héllo', slice, Buffer.from(' world')])
      const expected = Buffer.concat([
        Buffer.from('héllo', 'utf8'),
        Buffer.from([10, 11, 12, 13]),
        Buffer.from(' world', 'utf8'),
      ])

      const encoded = encodeCrc32(upstream)
      const sizes = checkCrc32Body(await buffer(encoded), expected)
      expect(sizes).toEqual([expected.byteLength])
    })

    test('supports CRC32C, CRC64NVME, SHA256, and trailer-less modes', async () => {
      const payload = Buffer.from('checksum payload verification data'.repeat(2000))
      const digestOf = async (Ctor: typeof Crc32c | typeof Crc64Nvme) => {
        const hash = new Ctor()
        hash.update(payload)
        return toBase64(await hash.digest())
      }

      for (const [location, Ctor, expectedDigest] of [
        [
          'x-amz-checksum-sha256',
          Hash.bind(null, 'sha256'),
          createHash('sha256').update(payload).digest('base64'),
        ],
        ['x-amz-checksum-crc32c', Crc32c, await digestOf(Crc32c)],
        ['x-amz-checksum-crc64nvme', Crc64Nvme, await digestOf(Crc64Nvme)],
      ] as const) {
        const encoded = getAwsChunkedEncodingStream(Readable.from([payload]), {
          ...crc32Options,
          checksumAlgorithmFn: Ctor,
          checksumLocationName: location,
        }) as Readable
        const parsed = parseAwsChunkedBody(await buffer(encoded))
        expect(parsed.payload).toEqual(payload)
        expect(parsed.trailers).toEqual({ [location]: expectedDigest })
      }

      const noChecksumEncoded = getAwsChunkedEncodingStream(Readable.from([payload]), {
        bodyLengthChecker: calculateBodyLength,
      }) as Readable
      const noChecksumParsed = parseAwsChunkedBody(await buffer(noChecksumEncoded))
      expect(noChecksumParsed.payload).toEqual(payload)
      expect(noChecksumParsed.trailers).toEqual({})
    })

    test('delegates Web ReadableStream inputs to pull-based buffered chunk encoding', async () => {
      const chunks = Array.from({ length: 40 }, (_, i) => new Uint8Array(1024).fill(i & 0xff))
      let index = 0
      const webStream = new ReadableStream<Uint8Array>({
        pull(controller) {
          if (index >= chunks.length) {
            controller.close()
            return
          }
          controller.enqueue(chunks[index++])
        },
      })

      const encoded = getAwsChunkedEncodingStream(webStream, crc32Options) as ReadableStream<
        Uint8Array | string
      >

      const reader = encoded.getReader()
      const wireParts: Buffer[] = []
      while (true) {
        const { value, done } = await reader.read()
        if (done) break
        wireParts.push(typeof value === 'string' ? Buffer.from(value, 'utf8') : Buffer.from(value))
      }

      const expected = Buffer.concat(chunks)
      checkCrc32Body(Buffer.concat(wireParts), expected)
    })
  })

  describe('error propagation and cleanup', () => {
    test('propagates upstream errors to standalone consumers', async () => {
      const upstream = new PassThrough()
      const consuming = buffer(encodeCrc32(upstream))
      upstream.write(Buffer.alloc(40 * 1024))
      const error = new Error('upstream failed')
      upstream.destroy(error)
      await expect(consuming).rejects.toBe(error)
    })

    test.each(['error', 'premature close'] as const)(
      'forwards an upstream %s to the request without sending a terminator',
      async (failure) => {
        const upstream = new PassThrough()
        const encoded = encodeCrc32(upstream)
        const received: Buffer[] = []
        const dest = new Writable({
          write(chunk: Buffer, _enc, cb) {
            received.push(chunk)
            cb()
          },
        })
        const destError = once(dest, 'error')
        // Smithy's HTTP handler pipes the body without attaching an error listener to it.
        encoded.pipe(dest)
        upstream.write(Buffer.alloc(40 * 1024, 0x61))
        await nextTurn()

        const error = failure === 'error' ? new Error('mid-stream failure') : undefined
        upstream.destroy(error)
        const [forwarded] = await destError
        if (error) {
          expect(forwarded).toBe(error)
        } else {
          expect(forwarded.message).toBe('Premature close')
        }
        const wire = Buffer.concat(received)
        expect(wire.length).toBeGreaterThan(0)
        expect(wire.includes('\r\n0\r\n')).toBe(false)
      }
    )

    test('forwards errors that occurred before the request was piped', async () => {
      const upstream = new PassThrough()
      const encoded = encodeCrc32(upstream)
      const error = new Error('failed before pipe')
      upstream.destroy(error)
      await nextTurn()

      const dest = new PassThrough()
      const destError = once(dest, 'error')
      encoded.pipe(dest)
      const [forwarded] = await destError
      expect(forwarded).toBe(error)
    })

    test.each(['mid-stream', 'before-pipe', 'observed-before-error'] as const)(
      'tears down the piped destination even when the encoder has an error listener (%s)',
      async (timing) => {
        const upstream = new PassThrough()
        const encoded = encodeCrc32(upstream)
        const error = new Error(`upstream ${timing} failure`)
        const observed = vi.fn()
        const dest = new PassThrough()
        const destError = once(dest, 'error')

        if (timing === 'mid-stream') {
          encoded.on('error', observed)
          encoded.pipe(dest)
          upstream.write(Buffer.alloc(40 * 1024, 0x61))
          await nextTurn()
          upstream.destroy(error)
        } else if (timing === 'before-pipe') {
          upstream.destroy(error)
          await nextTurn()
          encoded.on('error', observed)
          encoded.pipe(dest)
        } else {
          encoded.on('error', observed)
          upstream.destroy(error)
          await nextTurn()
          encoded.pipe(dest)
        }

        const [forwarded] = await destError
        expect(forwarded).toBe(error)
        await nextTurn()
        expect(observed).toHaveBeenCalledExactlyOnceWith(error)
        expect(encoded.destroyed).toBe(true)
      }
    )

    test.each(['close', 'error', 'finish'] as const)(
      'pauses and detaches the source on early destination %s',
      async (event) => {
        let produced = 0
        const chunkSize = event === 'close' ? 64 * 1024 : 16 * 1024
        const upstream = new Readable({
          highWaterMark: chunkSize,
          read() {
            produced += chunkSize
            this.push(Buffer.alloc(chunkSize))
          },
        })
        const started = Promise.withResolvers<void>()
        const dest = new Writable({
          // An early finish must clean up even if the destination never closes.
          autoDestroy: false,
          write(_chunk, _enc, cb) {
            started.resolve()
            setImmediate(cb)
          },
        })
        const encoded = encodeCrc32(upstream)
        try {
          const closed = once(encoded, 'close')
          encoded.pipe(dest)
          await started.promise
          if (event === 'error') {
            const destError = once(dest, 'error')
            const error = new Error('socket reset')
            dest.destroy(error)
            const [forwarded] = await destError
            expect(forwarded).toBe(error)
          } else if (event === 'finish') {
            dest.end()
          } else {
            dest.destroy()
          }
          await closed
          const producedAtClose = produced
          expect(encoded.destroyed).toBe(true)
          expect(upstream.isPaused()).toBe(true)
          for (const name of ['data', 'end', 'error', 'close']) {
            expect(upstream.listenerCount(name)).toBe(0)
          }
          expect(dest.listenerCount(errorMonitor)).toBe(0)
          await nextTurn()
          expect(produced).toBe(producedAtClose)
        } finally {
          encoded.destroy()
          dest.destroy()
          upstream.destroy()
        }
      }
    )

    test('detaches even when the destination fails synchronously during pipe', () => {
      const upstream = new PassThrough()
      const encoded = encodeCrc32(upstream)
      const dest = new PassThrough()
      const error = new Error('request failed')
      const onError = vi.fn()
      dest.on('error', onError)
      dest.on('pipe', () => dest.emit('error', error))

      encoded.pipe(dest)

      expect(onError).toHaveBeenCalledExactlyOnceWith(error)
      expect(encoded.destroyed).toBe(true)
      expect(upstream.listenerCount('error')).toBe(0)
      expect(upstream.listenerCount('close')).toBe(0)
      dest.destroy()
      upstream.destroy()
    })

    test('does not suppress unhandled destination errors', async () => {
      const upstream = new PassThrough()
      const encoded = encodeCrc32(upstream)
      const dest = new PassThrough()
      const onUncaught = vi.fn()
      process.on('uncaughtException', onUncaught)
      try {
        encoded.pipe(dest)
        const error = new Error('unhandled destination reset')
        dest.destroy(error)
        await nextTurn()

        expect(encoded.destroyed).toBe(true)
        expect(upstream.listenerCount('data')).toBe(0)
        expect(onUncaught).toHaveBeenCalledTimes(1)
        expect(onUncaught.mock.calls[0][0]).toBe(error)
      } finally {
        process.off('uncaughtException', onUncaught)
        upstream.destroy()
      }
    })

    test('forwards hash digest failures without emitting a zero-length terminator', async () => {
      class FailingChecksum {
        update() {}
        async digest(): Promise<Uint8Array> {
          throw new Error('digest failed')
        }
        reset() {}
      }

      const encoded = getAwsChunkedEncodingStream(Readable.from([Buffer.alloc(1024, 0x61)]), {
        ...crc32Options,
        checksumAlgorithmFn: FailingChecksum,
      }) as Readable

      const received: Buffer[] = []
      encoded.on('data', (chunk: Buffer) => received.push(chunk))
      const [err] = await once(encoded, 'error')
      expect(err.message).toBe('digest failed')
      expect(Buffer.concat(received).includes('\r\n0\r\n')).toBe(false)
    })
  })
})
