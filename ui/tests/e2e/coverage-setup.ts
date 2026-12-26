import { COVERAGE, setup } from './coverage'

export default function clean() {
  if (COVERAGE) setup()
}
