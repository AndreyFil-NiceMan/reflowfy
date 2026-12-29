// The coverage of the whole console, from the parts that several machines ran (`npm run
// test:e2e:part`): `npm run test:e2e:merge -- <folder of each part's report>...`. Fails as one run
// of all the tests does.
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { report } from './coverage.ts'

const parts = process.argv.slice(2).map((part) => join(part, 'raw'))
const missing = parts.filter((part) => !existsSync(part))
if (!parts.length || missing.length) throw new Error(`no coverage in ${missing.join(', ') || 'no folder'}`)
await report(parts).generate()
