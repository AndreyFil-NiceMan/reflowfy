import type { Pipeline, PipelineParameter } from '../api/types'

/**
 * A plausible Python source for a mock pipeline, written the way the framework's own
 * docs write one: a params TypedDict, the class, its hooks. Synthetic, like all mock data.
 */

const PY_TYPE: Record<string, string> = { str: 'str', int: 'int', float: 'float', bool: 'bool', date: 'str', list: 'List[str]' }

function camel(name: string): string {
  return name
    .split(/[_-]/)
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join('')
}

function pyValue(v: unknown): string {
  if (typeof v === 'boolean') return v ? 'True' : 'False'
  if (typeof v === 'number') return String(v)
  return JSON.stringify(v)
}

function paramLine(p: PipelineParameter): string {
  let t = p.choices ? `Literal[${p.choices.map((c) => JSON.stringify(c)).join(', ')}]` : (PY_TYPE[p.type] ?? 'str')
  if (!p.required) t = `NotRequired[${t}]`
  if (p.default !== undefined) t = `Annotated[${t}, Param(default=${pyValue(p.default)})]`
  return `    ${p.name}: ${t}`
}

function sourceCall(p: Pipeline): string {
  const parts = p.source.summary.split(' · ')
  switch (p.source.type) {
    case 'elastic':
      return `elastic_source(\n            hosts=[secret("ES_URL")],\n            index="${parts[1] ?? 'docs'}",\n            docs_per_job=500,\n            window_mode="range",\n        )`
    case 'sql':
      return `sql_source(\n            connection_url=secret("ORDERS_DB_URL"),\n            query="SELECT * FROM {{ table | ident }} WHERE updated_at >= {{ since }}::timestamp",\n            id_column="id",\n        )`
    case 's3':
      return `s3_source(bucket="${parts[1] ?? 'exports'}", prefix=params.get("prefix", ""))`
    default:
      return `id_based_api_source(url="https://${parts[1] ?? 'api'}/items/{id}")`
  }
}

function destinationCall(p: Pipeline): string {
  const parts = p.destination.summary.split(' · ')
  if (p.destination.type === 'kafka') {
    const key = parts.find((x) => x.startsWith('key '))
    return `kafka_destination(topic="${parts[1] ?? 'events'}"${key ? `, key="${key.slice(4)}"` : ''})`
  }
  if (p.destination.type === 'api') {
    const target = (parts[1] ?? '').split(' ').pop() ?? ''
    const perRecord = parts.includes('per record')
    return `api_destination(url="https://${target}"${perRecord ? ', per_record=True' : ', body={"records": records}'})`
  }
  return 'console_destination()'
}

export function pipelineFile(p: Pipeline): string {
  return `pipelines/${p.folder}/${p.name}.py`
}

export function pipelineSource(p: Pipeline): string {
  const Params = `${camel(p.name)}Params`
  const Cls = `${camel(p.name)}Pipeline`
  const base = p.kind === 'push' ? 'PushPipeline' : 'AbstractPipeline'
  const lines: string[] = []
  lines.push(`from reflowfy import ${[base, 'Destinations', 'Records', 'RuntimeParams', 'Transformations', p.job_retry ? 'JobRetryConfig' : null, p.schedules.length ? 'ScheduledRun' : null, 'Param'].filter(Boolean).join(', ')}`)
  lines.push(`from .steps import ${p.transformations.map((t) => t.name).join(', ') || 'passthrough'}`)
  lines.push('')
  lines.push('')
  lines.push(`class ${Params}(RuntimeParams, total=False):`)
  if (p.parameters.length === 0) lines.push('    pass')
  for (const prm of p.parameters) lines.push(paramLine(prm))
  lines.push('')
  lines.push('')
  lines.push(`class ${Cls}(${base}[${Params}]):`)
  lines.push(`    name = "${p.name}"`)
  if (p.records_per_job) lines.push(`    records_per_job = ${p.records_per_job}`)
  if (p.rate_limit) lines.push(`    rate_limit = ${p.rate_limit}  # jobs per minute`)
  if (!p.enable_duplicate_records) {
    lines.push('    enable_duplicate_records = False')
    if (p.dedup_key) lines.push(`    dedup_key = "${p.dedup_key}"`)
  }
  if (p.job_retry) {
    const r = p.job_retry
    lines.push(`    job_retry = JobRetryConfig(max_retries=${r.max_retries}, backoff_seconds=${r.backoff_seconds}, multiplier=${r.multiplier}, max_backoff_seconds=${r.max_backoff_seconds})`)
  }
  if (p.schedules.length > 0) {
    lines.push('    schedules = [')
    for (const s of p.schedules) {
      const params = Object.keys(s.params).length ? `, params=${JSON.stringify(s.params).replace(/true/g, 'True').replace(/false/g, 'False')}` : ''
      lines.push(`        ScheduledRun(name="${s.schedule_name}", cron="${s.cron}"${params}),`)
    }
    lines.push('    ]')
  }
  if (p.kind === 'pull') {
    lines.push('')
    lines.push(`    def define_source(self, params: ${Params}):`)
    lines.push(`        return ${sourceCall(p)}`)
  }
  lines.push('')
  lines.push(`    def define_transformations(self, records: Records, params: ${Params}) -> Transformations:`)
  lines.push(`        return [${p.transformations.map((t) => t.name).join(', ')}]`)
  lines.push('')
  lines.push(`    def define_destination(self, records: Records, params: ${Params}) -> Destinations:`)
  lines.push(`        return ${destinationCall(p)}`)
  if (p.has_end_hook) {
    lines.push('')
    lines.push('    def on_execution_complete(self, summary, params):')
    lines.push('        notify_owner(summary)  # runs once on the manager, never in reflowfy test')
  }
  return lines.join('\n') + '\n'
}
