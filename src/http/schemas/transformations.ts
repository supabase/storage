import { getConfig } from '../../config'

const { imgLimits } = getConfig()
const minDimension =
  Number.isSafeInteger(imgLimits.size.min) && imgLimits.size.min > 1 ? imgLimits.size.min : 0
const maxDimension =
  Number.isSafeInteger(imgLimits.size.max) && imgLimits.size.max > 0 ? imgLimits.size.max : 2000
const dimensionBase = {
  type: 'integer',
  finite: true,
  maximum: maxDimension,
  description: 'Zero leaves this dimension unspecified.',
  examples: [100],
} as const
const dimensionSchema =
  minDimension > 1
    ? ({ ...dimensionBase, anyOf: [{ minimum: minDimension }, { enum: [0] }] } as const)
    : ({ ...dimensionBase, minimum: 0 } as const)

export const transformationOptionsSchema = {
  type: 'object',
  properties: {
    height: dimensionSchema,
    width: dimensionSchema,
    resize: { type: 'string', enum: ['cover', 'contain', 'fill'] },
    format: { type: 'string', enum: ['origin', 'avif', 'webp'] },
    quality: { type: 'integer', finite: true, minimum: 20, maximum: 100 },
    gravity: {
      type: 'string',
      enum: ['no', 'so', 'ea', 'we', 'noea', 'nowe', 'soea', 'sowe', 'ce', 'sm', 'fp'],
      description:
        'Image gravity. Focal-point gravity (fp) requires both x_offset and y_offset in the 0-1 range.',
    },
    x_offset: {
      type: 'number',
      finite: true,
      examples: [0.1, 100],
      description:
        'Horizontal gravity offset. For directional gravity, values < 1 are relative and values >= 1 are absolute pixels. For focal-point gravity, must be between 0 and 1.',
    },
    y_offset: {
      type: 'number',
      finite: true,
      examples: [0.1, -100],
      description:
        'Vertical gravity offset. For directional gravity, values < 1 are relative and values >= 1 are absolute pixels. For focal-point gravity, must be between 0 and 1.',
    },
  },
  if: {
    type: 'object',
    properties: { gravity: { const: 'fp' } },
    required: ['gravity'],
  },
  // biome-ignore lint/suspicious/noThenProperty: part of the JSON schema spec
  then: {
    required: ['x_offset', 'y_offset'],
    properties: {
      x_offset: { type: 'number', minimum: 0, maximum: 1 },
      y_offset: { type: 'number', minimum: 0, maximum: 1 },
    },
  },
} as const
