// The demo's answers of the /analytics/* routes (mockAnalytics.ts), without its code: that is there
// once the demo is shown.
import { demo, type Demo } from './standIn'

export const dailyRuns: Demo['dailyRuns'] = (...args) => demo().dailyRuns(...args)
export const jobTrace: Demo['jobTrace'] = (...args) => demo().jobTrace(...args)
export const pipelineSummaries: Demo['pipelineSummaries'] = (...args) => demo().pipelineSummaries(...args)
export const skipReasons: Demo['skipReasons'] = (...args) => demo().skipReasons(...args)
export const slowestSteps: Demo['slowestSteps'] = (...args) => demo().slowestSteps(...args)
export const syncStreams: Demo['syncStreams'] = (...args) => demo().syncStreams(...args)
export const systemUsage: Demo['systemUsage'] = (...args) => demo().systemUsage(...args)
