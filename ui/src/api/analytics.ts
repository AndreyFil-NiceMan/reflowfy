// The demo's answers of the /analytics/* routes (mockAnalytics.ts), without its code: that is there
// once the demo is shown. And what the side panels still import from here, until they name the
// modules themselves.
import { demo, type Demo } from './standIn'

export { rangeAllowed, type RangeKey } from '../lib/range'
export { kibanaLogsUrl } from '../lib/kibana'
export { errorsExplorer } from './errorsOfRuns'

export const dailyRuns: Demo['dailyRuns'] = (...args) => demo().dailyRuns(...args)
export const jobTrace: Demo['jobTrace'] = (...args) => demo().jobTrace(...args)
export const pipelineSummaries: Demo['pipelineSummaries'] = (...args) => demo().pipelineSummaries(...args)
export const slowestSteps: Demo['slowestSteps'] = (...args) => demo().slowestSteps(...args)
export const syncStreams: Demo['syncStreams'] = (...args) => demo().syncStreams(...args)
export const systemUsage: Demo['systemUsage'] = (...args) => demo().systemUsage(...args)
