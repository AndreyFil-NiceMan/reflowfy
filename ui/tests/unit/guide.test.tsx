// The guide: offered once, led by the reader or by itself, and never acting on its own.
import { screen, waitFor, within } from '@testing-library/react'
import type { UserEvent } from '@testing-library/user-event'
import { beforeEach, describe, expect, it } from 'vitest'
import { LESSONS } from '../../src/lib/guide'
import { execution, fakeApi, noApi } from './fakeApi'
import { filterBy, onSource, renderAt } from './render'

const card = () => screen.getByRole('dialog', { name: (_, el) => el.classList.contains('guide-card') })
const says = (text: RegExp | string) => waitFor(() => expect(card()).toHaveTextContent(text))

async function lesson(name: RegExp, path = '/') {
  const app = await renderAt(path)
  await app.user.click(screen.getByRole('button', { name: 'Guide' }))
  await app.user.click(await screen.findByRole('button', { name }))
  return app
}

beforeEach(() => localStorage.clear())

describe('the guide', () => {
  beforeEach(() => noApi())

  it('is offered on the overview until it is answered, in this browser', async () => {
    const { user, unmount } = await renderAt('/')
    await user.click(await screen.findByRole('button', { name: 'No thanks' }))
    expect(screen.queryByText('New here?')).toBeNull()
    unmount()
    await renderAt('/')
    expect(screen.queryByText('New here?')).toBeNull()
    expect(screen.getByRole('button', { name: 'Guide' })).toBeInTheDocument()
  })

  it('walks a lesson to its end and marks it done', async () => {
    const { user } = await lesson(/Find your way around/)
    const { steps } = LESSONS[0]
    for (const [i, step] of steps.entries()) {
      await says(`${i + 1} of ${steps.length}`)
      expect(card()).toHaveTextContent(step.title)
      expect(document.activeElement).toHaveTextContent(step.title)
      await user.click(within(card()).getByRole('button', { name: i === steps.length - 1 ? 'Finish' : 'Next' }))
    }
    expect(await screen.findByRole('button', { name: /Find your way around.*Done/ })).toBeInTheDocument()
  })

  it('moves on when the reader does the step, on the real page', async () => {
    const { user, router } = await lesson(/why a run failed/)
    await says('Select State, then Failed.')
    expect(router.state.location.pathname).toBe('/executions')
    await filterBy(user, 'State', /Failed/)
    await says('Select a run.')
    await user.click((await screen.findAllByRole('row'))[1])
    await says('How much of it failed')
  })

  it('does a step for a reader who asks', async () => {
    const { user, router } = await lesson(/why a run failed/)
    await says('Select State, then Failed.')
    await user.click(within(card()).getByRole('button', { name: 'Do it for me' }))
    await waitFor(() => expect(router.state.location.search).toBe('?state=failed'))
    await says('Select a run.')
  })

  it('says so when the reader wanders off, and leads back', async () => {
    const { user, router } = await lesson(/Pause, cancel/)
    await says('Stop a run that is going')
    await user.click(within(card()).getByRole('button', { name: 'Next' }))
    await says('Hold a schedule')
    await user.click(screen.getByRole('link', { name: 'Settings' }))
    await says('You have left the page')
    expect(router.state.location.pathname).toBe('/settings')
    await user.click(within(card()).getByRole('button', { name: 'Take me back' }))
    await says('Hold a schedule')
    expect(router.state.location.pathname).toBe('/schedules')
  })

  const next = async (user: UserEvent, times: number) => {
    for (let i = 0; i < times; i++) await user.click(within(card()).getByRole('button', { name: /^(Next|Do it for me|Finish)$/ }))
  }

  it('stays when the panel of its step is closed, points at nothing, and leads back', async () => {
    const { user } = await lesson(/why a run failed/)
    await says('Select State, then Failed.')
    await next(user, 2)
    await says('How much of it failed')
    const panel = await screen.findByRole('dialog', { name: 'customer_sync' })
    await waitFor(() => expect(panel).toContainElement(card()))
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    await says('You have left the page')
    expect(document.querySelector('.guide-spot')).toBeNull()
    await user.click(within(card()).getByRole('button', { name: 'Take me back' }))
    await says('Jobs are counted by state')
    await waitFor(() => expect(document.querySelector('.guide-spot')).not.toBeNull())
  })

  it('starts the next lesson though the last one left a panel open', async () => {
    const { user, router } = await lesson(/why a run failed/)
    await says('Select State, then Failed.')
    for (let i = 1; i <= 6; i++) {
      await says(`${i} of 6`)
      await next(user, 1)
    }
    await user.click(await screen.findByRole('button', { name: /^Run a pipeline/ }))
    await says('Choose a pipeline')
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(router.state.location.search).toBe('')
  })

  it('goes back a step, and closes on Escape', async () => {
    const { user } = await lesson(/Find your way around/)
    await says('1 of 5')
    await user.click(within(card()).getByRole('button', { name: 'Next' }))
    await says('2 of 5')
    await user.click(within(card()).getByRole('button', { name: 'Back' }))
    await says('1 of 5')
    await user.keyboard('{Escape}')
    await waitFor(() => expect(document.querySelector('.guide-card')).toBeNull())
  })

  it('names only elements that a page has', () => {
    const files = import.meta.glob<string>('../../src/**/*.tsx', { eager: true, query: '?raw', import: 'default' })
    const source = Object.values(files).join('\n')
    // Built from the tab's key, the link's label, the run panel's steps, a column's filter, and a list that has runs.
    const built = ['tab-errors', 'run-states', 'runs', 'nav-pipelines', 'parameters', 'run-options', 'request']
    for (const name of LESSONS.flatMap((l) => l.steps.map((s) => s.target))) {
      if (!built.includes(name)) expect(source, name).toContain(`data-guide="${name}"`)
    }
  })
})

describe('the guide on a live deployment', () => {
  it('says what is missing when no run failed, and sends nothing', async () => {
    const api = fakeApi({ seed: false })
    const { user } = await lesson(/why a run failed/)
    await onSource('live')
    for (const _ of [1, 2]) await user.click(within(card()).getByRole('button', { name: 'Do it for me' }))
    await says('No run has failed recently')
    expect(api.calls.filter((c) => c.method !== 'GET')).toEqual([])
  })

  it('says so in the panel when a run has not what the step is about', async () => {
    const api = fakeApi({ seed: false })
    // It failed while it was planned: no failed job to retry.
    api.db.executions.push(execution({ execution_id: 'e-broken', state: 'failed', plan_complete: false, total_jobs: 0, jobs_completed: 0, jobs_failed: 0, error_message: 'The plan broke.' }))
    const { user } = await lesson(/why a run failed/)
    await onSource('live')
    for (let i = 1; i <= 5; i++) {
      await says(`${i} of 6`)
      await user.click(within(card()).getByRole('button', { name: /^(Next|Do it for me)$/ }))
    }
    await waitFor(() => expect(card()).toHaveTextContent('Retry failed jobs appears at the top'), { timeout: 4000 })
    expect(document.querySelector('[data-slot=sheet-content]')).toContainElement(card())
  })

  it('warns that Start is real', () => {
    const last = LESSONS.find((l) => l.id === 'run')!.steps.at(-1)!
    const text = last.text as (k: object) => string
    expect(text({ live: true })).toContain('for real')
    expect(text({ live: false })).toContain('demo data')
  })
})
