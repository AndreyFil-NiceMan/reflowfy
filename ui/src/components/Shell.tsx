import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { Link, Navigate, NavLink, Outlet, useLocation } from 'react-router-dom'
import {
  CircleHelp,
  LogOut,
  Moon,
  Pause,
  Search,
  Sun,
} from 'lucide-react'
import { failedRecently, failingNow, signOut, useStore } from '../api/store'
import { CommandPalette, Drawer } from './overlays'
import { Later } from './Later'
import { fetchTheRest, runPanel } from './parts'
import { PAGES, type ConsolePage } from '../lib/pages'
import { useAddressParams } from '../lib/addressParams'
import { closeRun, hasPanel } from '../lib/runAddress'
import { scheduleStanding } from '../lib/pipelines'
import { GuideLesson, GuideMenu } from './Guide'
import { guideMarks, markGuide, type Lesson } from '../lib/guide'
import { pickTheme, useDark } from '../lib/theme'
import { isSignedOut } from '../api/client'
import { usePageScroll } from '../lib/pageScroll'
import { Empty, Skeleton, Logo } from './bits'
import { Button } from '@/components/ui/button'
import { Sidebar, SidebarContent, SidebarFooter, SidebarGroup, SidebarGroupLabel, SidebarHeader, SidebarMenu, SidebarMenuBadge, SidebarMenuButton, SidebarMenuItem, SidebarProvider } from '@/components/ui/sidebar'
import { Kbd } from '@/components/ui/kbd'
import { Alert, AlertAction, AlertDescription } from '@/components/ui/alert'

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

/** The run in the address, over the page. */
function OpenRun() {
  const [params, change] = useAddressParams()
  const open = params.get('run') !== null
  const frame = (inside: ReactNode) => (
    <Drawer open title="Execution" onClose={() => change(closeRun)}>
      {inside}
    </Drawer>
  )
  return <Later of={runPanel} with={{}} wanted={open} waiting={frame(<Skeleton rows={6} />)} frame={frame} />
}

export function Shell() {
  const [palette, setPalette] = useState(false)
  const [guide, setGuide] = useState<'menu' | Lesson | null>(null)
  const [marks, setMarks] = useState(guideMarks)
  const openGuide = () => {
    setMarks(markGuide('seen'))
    setGuide('menu')
  }
  const closeGuide = useCallback(() => setGuide(null), [])
  const location = useLocation()
  usePageScroll()
  const dark = useDark()
  const running = useStore((s) => s.executions.filter((e) => e.state === 'running' || e.state === 'pending').length)
  const failing = useStore(failedRecently)
  const open = useStore(failingNow)
  // More than those read may be due.
  const dueMore = useStore((s) => s.dlq_unread > 0)
  const due = useStore((s) => s.dlq.filter((d) => Date.parse(d.scheduled_for) <= Date.now()).length)
  const paused = useStore((s) => s.schedules.filter((x) => scheduleStanding(x) === 'paused').length)
  const source = useStore((s) => s.source)
  const version = useStore((s) => s.config?.version)
  const pollError = useStore((s) => s.poll_error)
  const read = useStore((s) => s.loaded)
  const stale = read && Boolean(pollError)
  // Unknown (the demo, or a token still to be given): offered, as the way to the sign-in page.
  const auth = useStore((s) => s.config?.auth)

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      // The key marked K, whatever it types: on a Hebrew or Russian layout that is no Latin letter.
      const k = e.key.toLowerCase() === 'k' || (e.code === 'KeyK' && !/^[a-z]$/i.test(e.key))
      if ((e.metaKey || e.ctrlKey) && k) {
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

  useEffect(() => {
    if (read) return fetchTheRest()
  }, [read])

  /** What stands beside a page's name. */
  const counts: Record<string, ReactNode> = {
    '/executions': running > 0 && <SidebarMenuBadge aria-label={`${running} active`}>{running}</SidebarMenuBadge>,
    '/schedules': paused > 0 && (
      <SidebarMenuBadge className="bg-warn-soft text-warn" aria-label={`${paused} paused`}>
        <Pause aria-hidden="true" /> {paused}
      </SidebarMenuBadge>
    ),
    '/dlq': due > 0 && <SidebarMenuBadge aria-label={`${dueMore ? 'at least ' : ''}${due} due`}>{due}{dueMore && '+'}</SidebarMenuBadge>,
  }
  const link = ({ to, label, icon: Icon }: ConsolePage) => (
    <SidebarMenuItem key={to}>
      <SidebarMenuButton render={<NavLink to={to} end={to === '/'} data-guide={`nav-${label.toLowerCase()}`} />}>
        <Icon />
        {label}
        {counts[to]}
      </SidebarMenuButton>
    </SidebarMenuItem>
  )

  // Back from the sign-in page after signing out: what this page shows is no longer read.
  if (source === 'live' && isSignedOut()) return <Navigate replace to={`/sign-in?to=${encodeURIComponent(location.pathname + location.search)}`} />
  return (
    <SidebarProvider>
      <Sidebar aria-label="Main">
        <SidebarHeader className="px-4 pt-4 pb-2">
          <Link to="/" className="flex items-center gap-2 text-lg font-semibold tracking-tight text-foreground" aria-label="Reflowfy overview">
            <Logo />
            Reflowfy
          </Link>
        </SidebarHeader>
        <SidebarContent data-guide="nav">
          <SidebarGroup>
            <SidebarMenu>
              {PAGES.filter((p) => !p.admin).map(link)}
            </SidebarMenu>
          </SidebarGroup>
          <SidebarGroup>
            <SidebarGroupLabel>Admin</SidebarGroupLabel>
            <SidebarMenu>
              {PAGES.filter((p) => p.admin).map(link)}
              <SidebarMenuItem>
                <SidebarMenuButton type="button" onClick={openGuide}>
                  <CircleHelp /> Guide
                </SidebarMenuButton>
              </SidebarMenuItem>
              {auth !== false && (
                <SidebarMenuItem>
                  <SidebarMenuButton render={<Link to="/sign-in" onClick={signOut} />}>
                    <LogOut /> Sign out
                  </SidebarMenuButton>
                </SidebarMenuItem>
              )}
            </SidebarMenu>
          </SidebarGroup>
        </SidebarContent>
        <SidebarFooter className="gap-3 p-4 text-xs">
          {(failing > 0 || open > 0 || source === 'mock' || stale) && (
            <div className="rail-foot grid gap-3 border-t pt-4">
              {failing > 0 && (
                <Link to="/executions?state=failed&range=6h" className="flex items-center gap-2 hover:text-foreground">
                  <SidebarMenuBadge className="ml-0 bg-fail-soft text-fail">{failing}</SidebarMenuBadge> failed in the last 6 h
                </Link>
              )}
              {open > 0 && (
                <Link to="/executions?jobs=failed&state=active" className="flex items-center gap-2 hover:text-foreground">
                  <SidebarMenuBadge className="ml-0 bg-fail-soft text-fail">{open}</SidebarMenuBadge> running with failures
                </Link>
              )}
              {source === 'mock' && (
                <p className="text-muted-foreground">
                  <b>Mock data.</b> There is no API behind this page, so every pipeline, number and error here is synthetic.
                </p>
              )}
              {stale && (
                <p role="status">
                  <b className="text-warn">Not updating.</b> {pollError?.replace(/\.$/, '')}. Showing the last answer.
                </p>
              )}
            </div>
          )}
          <div className="rail-env grid gap-0.5 rounded-lg border p-2.5 text-muted-foreground">
            {source === 'mock' ? (
              <span>
                <strong className="text-foreground">Demo</strong> · no API here
              </span>
            ) : source === 'probing' ? (
              <span>
                <strong className="text-foreground">Connecting</strong>
              </span>
            ) : (
              <>
                <span>
                  <strong className="text-foreground">Live</strong> · this deployment
                </span>
                <span>{version ? `reflowfy-api ${version}` : 'connecting…'}</span>
              </>
            )}
          </div>
        </SidebarFooter>
      </Sidebar>
      <div className="flex min-w-0 flex-1 flex-col has-[.run-panel]:mr-[420px]">
        <header className="sticky top-0 z-30 flex h-14 items-center gap-2 border-b bg-card px-6 text-sm">
          <div id="crumbs-slot" className="mr-auto min-w-0" />
            <Button variant="outline" className="w-64 justify-start font-normal text-muted-foreground" data-guide="search" onClick={() => setPalette(true)} aria-label="Search (Ctrl K)">
              <Search />
              Search pipelines, runs…
              <Kbd className="ml-auto">Ctrl K</Kbd>
            </Button>
            <Button
              variant="ghost" size="icon"
              aria-label={dark ? 'Switch to light mode' : 'Switch to dark mode'}
              title={dark ? 'Switch to light mode' : 'Switch to dark mode'}
              onClick={() => pickTheme(dark ? 'light' : 'dark')}
            >
              {dark ? <Sun /> : <Moon />}
            </Button>
        </header>
        <main className="grid min-w-0 grid-cols-[minmax(0,1fr)] content-start gap-6 p-6" id="main">
          {location.pathname === '/' && !marks.includes('seen') && (
            <Alert role="note">
              <CircleHelp size={16} />
              <AlertDescription>
                <strong>New here?</strong> The guide shows you around on the real pages, one minute at a time.
              </AlertDescription>
              <AlertAction>
                <Button variant="ghost" size="sm" onClick={() => setMarks(markGuide('seen'))}>
                  No thanks
                </Button>
                <Button variant="outline" size="sm" onClick={openGuide}>
                  Open the guide
                </Button>
              </AlertAction>
            </Alert>
          )}
          {read || showsItself(location.pathname, source) ? <Outlet /> : <Connecting error={pollError} />}
        </main>
      </div>
      {/* Over any page. A page whose own panel is open shows it inside that one. */}
      {read && !hasPanel(location) && <OpenRun />}
      <CommandPalette open={palette} onClose={() => setPalette(false)} onGuide={openGuide} />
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
    </SidebarProvider>
  )
}
