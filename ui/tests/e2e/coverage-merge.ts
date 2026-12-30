// The coverage of the whole console, from the parts that several machines ran (`npm run
// test:e2e:part`): `npm run test:e2e:merge -- <how many parts> <folder of each part's report>...`.
// Fails under the limits, as one run of all the tests does.
import { existsSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { report, setup } from './coverage.ts'

const [count, ...folders] = process.argv.slice(2)
// One given twice stands in for none that is missing.
const parts = [...new Set(folders)].map((folder) => join(folder, 'raw'))
const counted = parts.filter((part) => existsSync(part) && readdirSync(part).some((f) => /^coverage-.*\.json$/.test(f)))
if (!parts.length || parts.length !== Number(count) || counted.length !== parts.length) {
  throw new Error(`coverage of ${counted.length} parts in the ${folders.length} folders given, not of ${count}`)
}
setup()
await report(parts).generate()
