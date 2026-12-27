import { ColumnInfo, GetExtensions, Row, Schema, Value } from './types'
import {
  ParserArrayDepthError,
  ParserArrayShapeError,
  ParserNullValueError,
} from './error'

type Token = string
type NullableToken = Token | null
export type ParseFunction<Extensions = never> = (
  value: Token,
  additionalInfo?: Omit<ColumnInfo, `type` | `dims`>
) => Value<Extensions>
type NullableParseFunction<Extensions = never> = (
  value: NullableToken,
  additionalInfo?: Omit<ColumnInfo, `type` | `dims`>
) => Value<Extensions>
/**
 * @typeParam Extensions - Additional types that can be parsed by this parser beyond the standard SQL types.
 *                         Defaults to no additional types.
 */
export type Parser<Extensions = never> = {
  [key: string]: ParseFunction<Extensions>
}

/** The common built-in types, by the name Postgres itself gives them. */
type PgTypeName =
  | `bit`
  | `bool`
  | `box`
  | `bpchar`
  | `bytea`
  | `cidr`
  | `circle`
  | `date`
  | `daterange`
  | `float4`
  | `float8`
  | `inet`
  | `int2`
  | `int4`
  | `int4range`
  | `int8`
  | `int8range`
  | `interval`
  | `json`
  | `jsonb`
  | `line`
  | `lseg`
  | `macaddr`
  | `macaddr8`
  | `money`
  | `name`
  | `numeric`
  | `numrange`
  | `oid`
  | `path`
  | `point`
  | `polygon`
  | `text`
  | `time`
  | `timestamp`
  | `timestamptz`
  | `timetz`
  | `tsquery`
  | `tsrange`
  | `tstzrange`
  | `tsvector`
  | `uuid`
  | `varbit`
  | `varchar`
  | `xml`

/**
 * A {@link Parser} whose keys an editor can complete. For a parameter only: read back,
 * a named key would be possibly undefined, which it is not in a {@link Parser}.
 */
export type NamedParser<Extensions = never> = Parser<Extensions> & {
  [type in PgTypeName]?: ParseFunction<Extensions>
}

export type TransformFunction<Extensions = never> = (
  message: Row<Extensions>
) => Row<Extensions>

const parseNumber = (value: string) => Number(value)
const parseBool = (value: string) => value === `true` || value === `t`
const parseBigInt = (value: string) => BigInt(value)

// JSON.parse rounds any integer past 2^53 to a double before a reviver sees the
// value; `context.source` (JSON source-text access) exposes the original literal
// so json/jsonb carry large integers as the exact bigints int8 already yields.
type JsonSourceContext = { source: string }

const integerLiteral = /^-?\d+$/

const reviveLosslessBigInt = (
  _key: string,
  value: unknown,
  context?: JsonSourceContext
): unknown =>
  typeof value === `number` &&
  !Number.isSafeInteger(value) &&
  context !== undefined &&
  integerLiteral.test(context.source)
    ? BigInt(context.source)
    : value

// A reviver makes JSON.parse walk the parsed value recursively, which overflows the call stack
// on a document nested a few thousand levels deep, though JSON.parse alone reads it and Postgres
// stores it. Only a run of 16 digits can be an integer past 2^53, so a document without one
// skips the reviver. One with such a run that is nested too deep keeps its numbers as doubles.
const unsafeIntegerCandidate = /\d{16}/

const parseJson = (value: string) => {
  if (!unsafeIntegerCandidate.test(value)) return JSON.parse(value)

  try {
    return JSON.parse(value, reviveLosslessBigInt)
  } catch (error) {
    if (error instanceof RangeError) return JSON.parse(value)
    throw error
  }
}
const identityParser: ParseFunction = (v: string) => v

export const defaultParser: Parser = {
  int2: parseNumber,
  int4: parseNumber,
  int8: parseBigInt,
  bool: parseBool,
  float4: parseNumber,
  float8: parseNumber,
  json: parseJson,
  jsonb: parseJson,
}

// Types whose default parser silently coerces an unexpected shape (a numeric
// literal to NaN, a boolean to false) instead of failing. A Postgres array
// literal can never be a scalar value of one of these, so its arrival under a
// scalar schema entry is a schema/wire mismatch we surface loudly.
const scalarTypesRejectingArrayLiterals = new Set([
  `int2`,
  `int4`,
  `int8`,
  `float4`,
  `float8`,
  `bool`,
])

const looksLikePgArrayLiteral = (value: string) =>
  value.startsWith(`{`) || value.startsWith(`[`)

// Postgres refuses an array of more than 6 dimensions (MAXDIM), so a literal
// nested deeper is not from Postgres and is refused before it can exhaust the
// stack of the recursive parser.
const MAX_ARRAY_DIMENSIONS = 6

const explicitArrayBoundsPrefix = /^(?:\[-?\d+:-?\d+\]){1,6}=(?=\{)/

// Taken from: https://github.com/electric-sql/pglite/blob/main/packages/pglite/src/types.ts#L233-L279
export function pgArrayParser<Extensions>(
  value: Token,
  parser?: NullableParseFunction<Extensions>
): Value<Extensions> {
  // JS arrays always start at zero. Keep the element order in every dimension.
  let i = explicitArrayBoundsPrefix.exec(value)?.[0].length ?? 0
  let char = null
  let str = ``
  let quoted = false
  let last = 0
  let p: string | undefined = undefined
  let depth = 0

  function extractValue(x: Token, start: number, end: number) {
    let val: Token | null = x.slice(start, end)
    val = val === `NULL` ? null : val
    return parser ? parser(val) : val
  }

  function loop(x: string): Array<Value<Extensions>> {
    const xs = []
    for (; i < x.length; i++) {
      char = x[i]
      if (quoted) {
        if (char === `\\`) {
          str += x[++i]
        } else if (char === `"`) {
          xs.push(parser ? parser(str) : str)
          str = ``
          quoted = x[i + 1] === `"`
          last = i + 2
        } else {
          str += char
        }
      } else if (char === `"`) {
        quoted = true
      } else if (char === `{`) {
        last = ++i
        if (++depth > MAX_ARRAY_DIMENSIONS) {
          throw new ParserArrayDepthError(MAX_ARRAY_DIMENSIONS)
        }
        xs.push(loop(x))
        depth--
      } else if (char === `}`) {
        quoted = false
        last < i && xs.push(extractValue(x, last, i))
        last = i + 1
        break
      } else if (char === `,` && p !== `}` && p !== `"`) {
        xs.push(extractValue(x, last, i))
        last = i + 1
      }
      p = char
    }
    last < i && xs.push(extractValue(x, last, i + 1))
    return xs
  }

  return loop(value)[0]
}

type CompiledColumnParser<Extensions> = {
  key: string
  parse: NullableParseFunction<Extensions>
}

type CompiledRowTransformer<Extensions> = (
  row: Record<string, Value<Extensions>>
) => Row<Extensions>

export class MessageParser<T extends Row<unknown>> {
  private parser: Parser<GetExtensions<T>>
  private transformer?: TransformFunction<GetExtensions<T>>
  private schemaCache = new WeakMap<
    Schema,
    CompiledRowTransformer<GetExtensions<T>>
  >()
  constructor(
    parser?: Parser<GetExtensions<T>>,
    transformer?: TransformFunction<GetExtensions<T>>
  ) {
    // Merge the provided parser with the default parser
    // to use the provided parser whenever defined
    // and otherwise fall back to the default parser
    this.parser = { ...defaultParser, ...parser }
    this.transformer = transformer
  }

  parse<Result>(messages: string, schema: Schema): Result {
    const parsed: unknown = JSON.parse(messages)
    if (typeof parsed !== `object` || parsed === null) {
      return parsed as Result
    }

    const transformRow = this.getRowTransformer(schema)
    if (Array.isArray(parsed)) {
      for (let i = 0; i < parsed.length; i++) {
        this.transformMessage(parsed[i], transformRow)
      }
    } else {
      this.transformMessage(parsed, transformRow)
    }

    return parsed as Result
  }

  /**
   * Parse an array of ChangeMessages from a snapshot response.
   * Applies type parsing and transformations to the value and old_value properties.
   */
  parseSnapshotData<Result>(
    messages: Array<unknown>,
    schema: Schema
  ): Array<Result> {
    const transformRow = this.getRowTransformer(schema)
    return messages.map((message) => {
      this.transformMessage(message, transformRow)
      return message as Result
    })
  }

  private transformMessage(
    message: unknown,
    transformRow: CompiledRowTransformer<GetExtensions<T>>
  ): void {
    if (
      typeof message !== `object` ||
      message === null ||
      Array.isArray(message)
    ) {
      return
    }

    const msg = message as Record<string, unknown>
    // Transform top-level `value` and `old_value` row objects on change messages.
    // A column named `value` inside a row or nested objects inside headers/jsonb
    // are never walked recursively.
    if (
      Object.hasOwn(msg, `value`) &&
      typeof msg.value === `object` &&
      msg.value !== null &&
      !Array.isArray(msg.value)
    ) {
      msg.value = transformRow(
        msg.value as Record<string, Value<GetExtensions<T>>>
      )
    }

    if (
      Object.hasOwn(msg, `old_value`) &&
      typeof msg.old_value === `object` &&
      msg.old_value !== null &&
      !Array.isArray(msg.old_value)
    ) {
      msg.old_value = transformRow(
        msg.old_value as Record<string, Value<GetExtensions<T>>>
      )
    }
  }

  private getRowTransformer(
    schema: Schema
  ): CompiledRowTransformer<GetExtensions<T>> {
    let compiled = this.schemaCache.get(schema)
    if (compiled === undefined) {
      compiled = this.compileSchema(schema)
      this.schemaCache.set(schema, compiled)
    }
    return compiled
  }

  private compileSchema(
    schema: Schema
  ): CompiledRowTransformer<GetExtensions<T>> {
    const columnParsers: Array<CompiledColumnParser<GetExtensions<T>>> = []
    const notNullIdentityKeys: Array<string> = []

    for (const key of Object.keys(schema)) {
      if (!Object.hasOwn(schema, key)) continue
      const columnInfo = schema[key]
      if (!columnInfo) continue

      const { type: typ, dims: dimensions, ...additionalInfo } = columnInfo
      const isNullable = !(columnInfo.not_null ?? false)
      const typeParser =
        (Object.hasOwn(this.parser, typ) ? this.parser[typ] : undefined) ??
        identityParser

      if (dimensions && dimensions > 0) {
        // It's an array. A NOT NULL constraint applies to the array value, never
        // to its elements: `int[] NOT NULL` still permits `{1,NULL,3}`. So the
        // element parser is always nullable and only the array value itself is
        // held to `not_null`.
        let elementParser: NullableParseFunction<GetExtensions<T>> | undefined
        if (typeParser !== identityParser) {
          const elementInfo = { ...additionalInfo, not_null: false }
          elementParser = (el) =>
            el === null ? null : typeParser(el, elementInfo)
        }

        columnParsers.push({
          key,
          parse: isNullable
            ? (value) =>
                value === null ? null : pgArrayParser(value, elementParser)
            : (value) => {
                if (value === null) {
                  throw new ParserNullValueError(key)
                }
                return pgArrayParser(value, elementParser)
              },
        })
        continue
      }

      if (typeParser === identityParser) {
        if (!isNullable) {
          notNullIdentityKeys.push(key)
        }
        continue
      }

      const rejectArrayLiteral =
        Object.hasOwn(defaultParser, typ) &&
        typeParser === defaultParser[typ] &&
        scalarTypesRejectingArrayLiterals.has(typ)

      const parse: NullableParseFunction<GetExtensions<T>> = rejectArrayLiteral
        ? isNullable
          ? (value) => {
              if (value === null) return null
              if (looksLikePgArrayLiteral(value)) {
                throw new ParserArrayShapeError(key, typ)
              }
              return typeParser(value, additionalInfo)
            }
          : (value) => {
              if (value === null) {
                throw new ParserNullValueError(key)
              }
              if (looksLikePgArrayLiteral(value)) {
                throw new ParserArrayShapeError(key, typ)
              }
              return typeParser(value, additionalInfo)
            }
        : isNullable
          ? (value) =>
              value === null ? null : typeParser(value, additionalInfo)
          : (value) => {
              if (value === null) {
                throw new ParserNullValueError(key)
              }
              return typeParser(value, additionalInfo)
            }

      columnParsers.push({ key, parse })
    }

    const transformer = this.transformer

    if (columnParsers.length === 0 && notNullIdentityKeys.length === 0) {
      return transformer ? (row) => transformer(row) : (row) => row
    }

    return (row) => {
      for (let i = 0; i < notNullIdentityKeys.length; i++) {
        const key = notNullIdentityKeys[i]
        if (Object.hasOwn(row, key) && row[key] === null) {
          throw new ParserNullValueError(key)
        }
      }

      for (let i = 0; i < columnParsers.length; i++) {
        const col = columnParsers[i]
        if (Object.hasOwn(row, col.key)) {
          row[col.key] = col.parse(row[col.key] as NullableToken)
        }
      }

      return transformer ? transformer(row) : row
    }
  }
}
