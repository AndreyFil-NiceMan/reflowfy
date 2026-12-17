import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import type { Pipeline } from '../../src/api/types'
import { pipelineFile, pipelineSource } from '../../src/lib/pipelineSource'

const byName = (n: string) => structuredClone(PIPELINES.find((p) => p.name === n)!)

describe('pipelineSource', () => {
  it('names the file after the folder and the pipeline', () => {
    expect(pipelineFile(byName('orders_to_kafka'))).toBe('pipelines/orders/orders_to_kafka.py')
  })

  it('writes a pull pipeline with params, dedup, retries, schedules and a hook', () => {
    const src = pipelineSource(byName('orders_to_kafka'))
    expect(src).toContain('from reflowfy import AbstractPipeline, Destinations, Records, RuntimeParams, Transformations, JobRetryConfig, ScheduledRun, Param')
    expect(src).toContain('class OrdersToKafkaParams(RuntimeParams, total=False):')
    expect(src).toContain('    since: str')
    expect(src).toContain('    filter_status: Annotated[NotRequired[Literal["active", "inactive", "all"]], Param(default="active")]')
    expect(src).toContain('    docs_per_job: Annotated[NotRequired[int], Param(default=5000)]')
    expect(src).toContain('    rate_limit = 600  # jobs per minute')
    expect(src).toContain('    enable_duplicate_records = False')
    expect(src).toContain('    dedup_key = "order_id"')
    expect(src).toContain('    job_retry = JobRetryConfig(')
    expect(src).toContain('ScheduledRun(name="nightly"')
    expect(src).toContain('elastic_source(')
    expect(src).toContain('index="orders-*"')
    expect(src).toContain('kafka_destination(topic="order-events", key="{order_id}")')
    expect(src).toContain('def on_execution_complete')
    expect(src.endsWith('\n')).toBe(true)
  })

  it('writes a push pipeline with no define_source', () => {
    const src = pipelineSource(byName('order_enrichment'))
    expect(src).toContain('class OrderEnrichmentPipeline(PushPipeline[OrderEnrichmentParams]):')
    expect(src).toContain('    records_per_job = 100')
    expect(src).not.toContain('define_source')
    expect(src).toContain('api_destination(url="https://pricing-svc/orders/{order_id}", per_record=True)')
  })

  it('writes each source and destination kind', () => {
    expect(pipelineSource(byName('customer_sync'))).toContain('sql_source(')
    expect(pipelineSource(byName('customer_sync'))).toContain('    dry_run: Annotated[NotRequired[bool], Param(default=False)]')
    expect(pipelineSource(byName('invoice_export'))).toContain('s3_source(bucket="invoices-raw/{date}/"')
    expect(pipelineSource(byName('invoice_export'))).toContain('body={"records": records}')
    expect(pipelineSource(byName('invoice_export'))).toContain('include_credit_notes: Annotated[NotRequired[bool], Param(default=True)]')
    expect(pipelineSource(byName('fx_rates_ingest'))).toContain('id_based_api_source(url="https://rates-api/latest/items/{id}")')
    expect(pipelineSource(byName('fx_rates_ingest'))).toContain('    pass')
    expect(pipelineSource(byName('contact_dedup'))).toContain('console_destination()')
  })

  it('falls back when summaries are short and the pipeline has no steps', () => {
    const p: Pipeline = {
      ...byName('catalog_snapshot'),
      schedules: [{ ...byName('catalog_snapshot').schedules[0], params: { full: true, partial: false } }],
      transformations: [],
      enable_duplicate_records: false,
      dedup_key: null,
    }
    const kinds: [Pipeline['source']['type'], string][] = [['elastic', 'docs'], ['s3', 'exports'], ['api', 'api']]
    for (const [type, word] of kinds) {
      expect(pipelineSource({ ...p, source: { type, summary: type } })).toContain(word)
    }
    const src = pipelineSource({ ...p, destination: { type: 'kafka', summary: 'kafka' } })
    expect(src).toContain('kafka_destination(topic="events")')
    expect(src).toContain('from .steps import passthrough')
    expect(src).toContain('params={"full":True,"partial":False}')
    expect(src).not.toContain('dedup_key')
    expect(pipelineSource({ ...p, destination: { type: 'api', summary: 'api' } })).toContain('api_destination(url="https://"')
    const odd = pipelineSource({ ...p, parameters: [{ name: 'x', type: 'weird' as never, required: true, description: '' }] })
    expect(odd).toContain('    x: str')
  })
})
