import { useQuery } from '@tanstack/react-query'
import { useMatch } from 'react-router'
import { clustersQuery } from './api'

const storageKey = 'kafscope-cluster'

export function rememberCluster(id: string) {
  try {
    localStorage.setItem(storageKey, id)
  } catch {
    // Storage can be blocked. Kafscope then starts on the first cluster.
  }
}

function remembered() {
  try {
    return localStorage.getItem(storageKey)
  } catch {
    return null
  }
}

/** The cluster in the address, else the last one used, else the first. */
export function useCurrentCluster() {
  const urlId = useMatch('/c/:clusterId/*')?.params.clusterId
  const { data: clusters } = useQuery(clustersQuery)
  if (urlId) return clusters?.find((c) => c.id === urlId)
  return clusters?.find((c) => c.id === remembered()) ?? clusters?.[0]
}

export const clusterPath = (id: string, page: string) => `/c/${encodeURIComponent(id)}/${page}`
