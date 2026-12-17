import { describeMetastoreConformance } from '@internal/metastore/adapters/conformance'
import { dynamoTestBackend } from './utils/metastore'

const backend = dynamoTestBackend()

afterAll(() => backend.destroy())

describeMetastoreConformance(backend)
