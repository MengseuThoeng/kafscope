import type { Cluster } from '@/features/clusters/api'
import { Bell, Braces, Cable, KeyRound, Layers, MessageSquareText, Server, Users } from 'lucide-react'

/** `key` is the letter that follows `g` in the shortcut. */
const items = [
  { page: 'brokers', label: 'Brokers', icon: Server, key: 'b' },
  { page: 'topics', label: 'Topics', icon: Layers, key: 't' },
  { page: 'consumers', label: 'Consumers', icon: Users, key: 'c' },
  { page: 'alerts', label: 'Alerts', icon: Bell, key: 'a' },
  { page: 'messages', label: 'Messages', icon: MessageSquareText, key: 'm' },
  { page: 'acls', label: 'ACLs', icon: KeyRound, key: 'l' },
  { page: 'schemas', label: 'Schemas', icon: Braces, key: 's' },
  { page: 'connect', label: 'Connect', icon: Cable, key: 'k' },
] as const

/** Schemas and Connect only show up for clusters that have them. */
export const navItems = (cluster: Cluster | undefined) =>
  items.filter(({ page }) =>
    page === 'connect' ? !!cluster?.connect.length : page === 'schemas' ? !!cluster?.schemaRegistry.url : true,
  )
