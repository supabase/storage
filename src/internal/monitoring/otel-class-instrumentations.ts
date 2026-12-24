import { PgTenantConnection } from '@internal/database'
import { S3Client } from '@platformatic/fast-s3'
import { S3Backend } from '@storage/backend'
import { StoragePgDB } from '@storage/database'
import { ObjectStorage } from '@storage/object'
import { PgLock, S3Store } from '@storage/protocols/tus'
import { Storage } from '@storage/storage'
import { Uploader } from '@storage/uploader'
import { StreamSplitter } from '@tus/server'
import { ClassInstrumentation } from './otel-instrumentation'

export const classInstrumentations = [
  new ClassInstrumentation({
    targetClass: Storage,
    enabled: true,
    methodsToInstrument: [
      'findBucket',
      'getBucketLifecycle',
      'putBucketLifecycle',
      'deleteBucketLifecycle',
      'listBuckets',
      'createBucket',
      'updateBucket',
      'countObjects',
      'deleteBucket',
      'emptyBucket',
      'healthcheck',
    ],
  }),
  new ClassInstrumentation({
    targetClass: ObjectStorage,
    enabled: true,
    methodsToInstrument: [
      'uploadNewObject',
      'uploadOverridingObject',
      'deleteObject',
      'deleteObjects',
      'updateObjectOwner',
      'findObject',
      'findObjects',
      'copyObject',
      'moveObject',
      'searchObjects',
      'listObjectsV2',
      'signObjectUrl',
      'signObjectUrls',
      'signUploadObjectUrl',
      'verifyObjectSignature',
    ],
  }),
  new ClassInstrumentation({
    targetClass: Uploader,
    enabled: true,
    methodsToInstrument: ['canUpload', 'prepareUpload', 'upload', 'completeUpload'],
  }),
  // v1's Event.send/batchSend instrumentation is gone with the statics; produce tracing
  // belongs in a queue produce middleware (follow-up).
  new ClassInstrumentation({
    targetClass: S3Backend,
    enabled: true,
    methodsToInstrument: [
      'getObject',
      'putObject',
      'deleteObject',
      'listObjects',
      'copyObject',
      'headObject',
      'createMultipartUpload',
      'uploadPart',
      'completeMultipartUpload',
      'abortMultipartUpload',
      'listMultipartUploads',
      'listParts',
      'getSignedUrl',
      'createBucket',
      'deleteBucket',
      'listBuckets',
      'getBucketLocation',
      'uploadObject',
      'privateAssetUrl',
    ],
  }),
  new ClassInstrumentation({
    targetClass: StoragePgDB,
    enabled: true,
    methodsToInstrument: ['runQuery'],
    setName: (name, attrs) => {
      if (typeof attrs.queryName === 'string') {
        return name + '.' + attrs.queryName
      }
      return name
    },
    setAttributes: {
      runQuery: (queryName) => {
        return {
          queryName: String(queryName),
        }
      },
    },
  }),
  new ClassInstrumentation({
    targetClass: PgTenantConnection,
    enabled: true,
    methodsToInstrument: ['transaction', 'setScope'],
  }),
  new ClassInstrumentation({
    targetClass: S3Store,
    enabled: true,
    methodsToInstrument: [
      'write',
      'create',
      'remove',
      'getUpload',
      'declareUploadLength',
      'uploadIncompletePart',
      'uploadPart',
      'downloadIncompletePart',
      'uploadParts',
    ],
    setName: (name) => 'Tus.' + name,
  }),
  new ClassInstrumentation({
    targetClass: StreamSplitter,
    enabled: true,
    methodsToInstrument: ['emitEvent'],
    setName: (name, attrs) => {
      if (typeof attrs.event === 'string') {
        return name + '.' + attrs.event
      }
      return name
    },
    setAttributes: {
      emitEvent(this: unknown, event) {
        const splitter = this as unknown as StreamSplitter
        return {
          part: splitter.part,
          event: String(event),
        }
      },
    },
  }),
  new ClassInstrumentation({
    targetClass: PgLock,
    enabled: true,
    methodsToInstrument: ['lock', 'unlock', 'acquireLock'],
  }),
  new ClassInstrumentation({
    targetClass: S3Client,
    enabled: true,
    // Every operation goes through send(), including the parts of a multipart upload().
    methodsToInstrument: ['send', 'upload'],
    setAttributes: {
      send: (operation) => {
        return {
          operation: getOperationName(operation),
        }
      },
    },
    setName: (name, attrs) =>
      typeof attrs.operation === 'string' ? 'S3.' + attrs.operation : name,
  }),
]

// Keeps the span names of the AWS SDK commands, e.g. S3.GetObjectCommand
function getOperationName(operation: unknown): string {
  const name = (operation as { name?: unknown } | null)?.name
  return typeof name === 'string' ? `${name}Command` : 'unknown'
}

export async function loadClassInstrumentations() {
  return classInstrumentations
}
