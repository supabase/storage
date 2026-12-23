import { describeMetastoreConformance } from '@internal/metastore/adapters/conformance'
import { postgresTestBackend } from './utils/metastore'

const backend = postgresTestBackend()

afterAll(() => backend.destroy())

describeMetastoreConformance(backend)
