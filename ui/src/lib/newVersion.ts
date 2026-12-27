// A page left open while the server was upgraded: the files of its version are gone, those of the
// new one are named by the new index.html.
const RELOADED = 'reflowfy.reloaded'

/** Load the page again if the server has another version of the console than this page's; when the
 * reader asked for it, any version. `wanted` is asked last: a reader who has gone elsewhere meanwhile
 * may be typing there. False: there is nothing to gain from it, or no answer, or this
 * page has just come from doing so: with two versions served side by side it would go on and on. */
export async function takeNewVersion(asked: boolean, wanted: () => boolean): Promise<boolean> {
  const own = document.querySelector('script[type=module][src]')?.getAttribute('src') ?? ''
  const page = await fetch('./', { cache: 'no-store' }).then((r) => (r.ok ? r.text() : null), () => null)
  if (page === null || !wanted()) return false
  if (!asked && (page.includes(own) || Date.now() - Number(sessionStorage.getItem(RELOADED)) < 60_000)) return false
  sessionStorage.setItem(RELOADED, String(Date.now()))
  location.reload()
  return true
}
