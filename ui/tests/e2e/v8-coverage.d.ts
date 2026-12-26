// The package has no types of its own.
declare module '@bcoe/v8-coverage' {
  export function mergeProcessCovs<T extends { url: string }>(covs: { result: T[] }[]): { result: T[] }
}
