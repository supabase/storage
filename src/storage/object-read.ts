import { isMissingBackendObject } from './backend/adapter'

/**
 * Reads the content an object row points at. An overwrite or a delete can remove
 * that content after the row was looked up, so when it is missing the row is
 * resolved again and the read retried once against the version it has now.
 */
export async function readObjectContent<T extends { version?: string }, R>(params: {
  object: T
  resolveObject?: () => Promise<T>
  read: (object: T) => Promise<R>
  signal?: AbortSignal
}): Promise<R> {
  const { object, resolveObject, read, signal } = params
  try {
    return await read(object)
  } catch (error) {
    if (!resolveObject || !isMissingBackendObject(error)) {
      throw error
    }
    signal?.throwIfAborted()
    const current = await resolveObject()
    signal?.throwIfAborted()
    if (current.version === object.version) {
      throw error
    }
    return read(current)
  }
}
