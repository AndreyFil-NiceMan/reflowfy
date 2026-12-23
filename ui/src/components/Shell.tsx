import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { Link, NavLink, Outlet, useLocation, useNavigate } from 'react-router-dom'
import {
  Activity,
  CalendarClock,
  CircleAlert,
  CircleHelp,
  LogOut,
  Inbox,
  LayoutGrid,
  ListOrdered,
  Menu,
  Pause,
  Play,
  Search,
  Settings,
  Workflow,
} from 'lucide-react'
import { useStore } from '../api/store'
import { CommandPalette } from './overlays'
import { GuideLesson, GuideMenu } from './Guide'
import { guideMarks, markGuide, type Lesson } from '../lib/guide'
import { TOKEN_KEY } from '../api/client'
import { Empty, Skeleton, useNow } from './bits'

function Clock() {
  const now = useNow(1000)
  const d = new Date(now)
  const hh = String(d.getHours()).padStart(2, '0')
  const mm = String(d.getMinutes()).padStart(2, '0')
  const ss = String(d.getSeconds()).padStart(2, '0')
  return (
    <div>
      <div className="clock num" aria-label={`Local time ${hh}:${mm}`}>
        {hh}:{mm}
        <span className="clock-sec">:{ss}</span>
      </div>
      <div className="clock-bar" aria-hidden="true">
        <span style={{ width: `${(d.getSeconds() / 59) * 100}%` }} />
      </div>
      <div className="clock-date">
        {d.toLocaleDateString('en-GB', { weekday: 'long', day: 'numeric', month: 'long' })}
      </div>
    </div>
  )
}

/** Is the page ready to show? Every list has been read, or the page says for itself what is loading:
 * settings always, the runs (shown while the catalog is slow) once it is known where they are read. */
const showsItself = (path: string, source: string) =>
  /^\/settings(\/|$)/.test(path) || (source !== 'probing' && /^\/executions(\/|$)/.test(path))

/** In place of a page until its lists have been read: an empty one would say there is nothing here. */
function Connecting({ error }: { error: string | null }) {
  if (!error) return <Skeleton rows={8} />
  return (
    <Empty title="The console cannot reach Reflowfy yet">
      <strong role="alert">{error}</strong>
      <br />
      Trying again every few seconds.
    </Empty>
  )
}

export function Shell() {
  const navigate = useNavigate()
  const [palette, setPalette] = useState(false)
  const [navOpen, setNavOpen] = useState(false)
  const [guide, setGuide] = useState<'menu' | Lesson | null>(null)
  const [marks, setMarks] = useState(guideMarks)
  const openGuide = () => {
    setMarks(markGuide('seen'))
    setGuide('menu')
  }
  const closeGuide = useCallback(() => setGuide(null), [])
  const location = useLocation()
  const running = useStore((s) => s.executions.filter((e) => e.state === 'running' || e.state === 'pending').length)
  const failing = useStore((s) => s.executions.filter((e) => e.state === 'failed' && Date.parse(e.created_at) > Date.now() - 6 * 3600_000).length)
  const due = useStore((s) => s.dlq.filter((d) => Date.parse(d.scheduled_for) <= Date.now()).length)
  const paused = useStore((s) => s.schedules.filter((x) => x.paused).length)
  const source = useStore((s) => s.source)
  const version = useStore((s) => s.config?.version)
  const pollError = useStore((s) => s.poll_error)
  const read = useStore((s) => s.loaded)
  // Unknown (the demo, or a token still to be given): offered, as the way to the sign-in page.
  const auth = useStore((s) => s.config?.auth)

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        setPalette((p) => !p)
      } else if (e.key === '/' && !(e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement)) {
        e.preventDefault()
        setPalette(true)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  useEffect(() => setNavOpen(false), [location.pathname])

  const link = (to: string, icon: ReactNode, label: string, count?: ReactNode) => (
    <NavLink to={to} end={to === '/'} className="nav-link">
      {icon}
      {label}
      {count}
    </NavLink>
  )

  return (
    <div className="shell" data-nav={navOpen ? 'open' : 'closed'}>
      <aside className="rail" aria-label="Main">
        <Link to="/" className="rail-brand" aria-label="Reflowfy overview">
          <img className="wordmark-mark" src="./logo.svg" alt="" />
          <span className="wordmark">Reflowfy</span>
        </Link>
        <div className="rail-env">
          {source === 'mock' ? (
            <>
              <span>
                <strong>Demo</strong> · no API here
              </span>
              <span>reflowfy 1.1.14 (mock)</span>
            </>
          ) : source === 'probing' ? (
            <span>
              <strong>Connecting</strong>
            </span>
          ) : (
            <>
              <span>
                <strong>Live</strong> · this deployment
              </span>
              <span>{version ? `reflowfy-api ${version}` : 'connecting…'}</span>
            </>
          )}
        </div>
        <nav data-guide="nav">
          {link('/', <LayoutGrid size={17} />, 'Overview')}
          {link(
            '/executions',
            <ListOrdered size={17} />,
            'Executions',
            running > 0 ? <span className="nav-count" aria-label={`${running} active`}>{running}</span> : undefined,
          )}
          {link('/pipelines', <Workflow size={17} />, 'Pipelines')}
          {link('/errors', <CircleAlert size={17} />, 'Errors')}
          {link(
            '/schedules',
            <CalendarClock size={17} />,
            'Schedules',
            paused > 0 ? (
              <span className="nav-count nav-count-warn" aria-label={`${paused} paused`}>
                <Pause size={10} aria-hidden="true" /> {paused}
              </span>
            ) : undefined,
          )}
          {link('/dlq', <Inbox size={17} />, 'DLQ', due > 0 ? <span className="nav-count" aria-label={`${due} due`}>{due}</span> : undefined)}
          <div className="rail-section">Admin</div>
          {link('/system', <Activity size={17} />, 'System')}
          {link('/settings', <Settings size={17} />, 'Settings')}
          <button type="button" className="nav-link" onClick={openGuide}>
            <CircleHelp size={17} /> Guide
          </button>
          {auth !== false && (
            <Link to="/sign-in" className="nav-link" onClick={() => sessionStorage.removeItem(TOKEN_KEY)}>
              <LogOut size={17} /> Sign out
            </Link>
          )}
        </nav>
        <div className="rail-foot">
          <Clock />
          {failing > 0 && (
            <Link to="/executions?state=failed" className="board-link" style={{ marginTop: 12 }}>
              <span className="nav-count alert" style={{ marginLeft: 0 }}>{failing}</span> failed in the last 6 h
            </Link>
          )}
          {source === 'mock' && (
            <p className="mock-flag">
              <b>Mock data.</b> There is no API behind this page, so every pipeline, number and error here is synthetic.
            </p>
          )}
          {read && pollError && (
            <p className="mock-flag" role="status">
              <b>Not updating.</b> {pollError}. Showing the last answer.
            </p>
          )}
        </div>
      </aside>
      <div className="main">
        <header className="topbar">
          <button className="btn btn-ghost btn-icon menu-btn" aria-label="Open navigation" onClick={() => setNavOpen(true)}>
            <Menu size={18} />
          </button>
          <div id="crumbs-slot" className="crumbs" />
          <div className="topbar-actions">
            <button className="search-trigger" data-guide="search" onClick={() => setPalette(true)} aria-label="Search (Ctrl K)">
              <Search size={15} />
              <span className="label">Search pipelines, runs…</span>
              <kbd>Ctrl K</kbd>
            </button>
            <button type="button" className="btn btn-primary" data-guide="run-pipeline" onClick={() => navigate('/pipelines?run=1')}>
              <Play size={14} /> Run pipeline
            </button>
          </div>
        </header>
        <main className="page" id="main">
          {location.pathname === '/' && !marks.includes('seen') && (
            <div className="callout callout-info" role="note">
              <CircleHelp size={16} />
              <div>
                <strong>New here?</strong> The guide shows you around on the real pages, one minute at a time.
              </div>
              <div className="actions">
                <button className="btn btn-sm btn-ghost" onClick={() => setMarks(markGuide('seen'))}>
                  No thanks
                </button>
                <button className="btn btn-sm" onClick={openGuide}>
                  Open the guide
                </button>
              </div>
            </div>
          )}
          {read || showsItself(location.pathname, source) ? <Outlet /> : <Connecting error={pollError} />}
        </main>
      </div>
      <CommandPalette open={palette} onClose={() => setPalette(false)} />
      <GuideMenu open={guide === 'menu'} done={marks} onClose={() => setGuide((g) => (g === 'menu' ? null : g))} onPick={setGuide} />
      {guide !== null && guide !== 'menu' && (
        <GuideLesson
          key={guide.id}
          lesson={guide}
          onClose={closeGuide}
          onDone={() => {
            setMarks(markGuide(guide.id))
            setGuide('menu')
          }}
        />
      )}
    </div>
  )
}
