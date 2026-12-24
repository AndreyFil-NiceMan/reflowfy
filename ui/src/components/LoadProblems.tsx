import { CircleAlert } from 'lucide-react'
import { Alert, AlertDescription } from '@/components/ui/alert'

/** What of the project did not load, as `GET /pipelines` says it: a file that fails to import, a
 * pipeline that cannot be built, two with one name. Nothing else on the page shows them. */
export function LoadProblems({ problems }: { problems: string[] }) {
  if (problems.length === 0) return null
  return (
    <Alert variant="destructive" role="alert">
      <CircleAlert size={16} />
      <AlertDescription>
        <strong>{problems.length === 1 ? 'One problem' : `${problems.length} problems`} in the project’s files.</strong> What does not load cannot run.
        <ul style={{ margin: '6px 0 0', paddingLeft: 18 }}>
          {problems.map((p) => (
            <li key={p} className="mono" style={{ fontSize: 12, overflowWrap: 'anywhere' }}>
              {p}
            </li>
          ))}
        </ul>
      </AlertDescription>
    </Alert>
  )
}
