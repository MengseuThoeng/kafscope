import { Layers, MessageSquareText, Server, Users } from 'lucide-react'

/** `key` is the letter that follows `g` in the shortcut. */
export const navItems = [
  { to: '/brokers', label: 'Brokers', icon: Server, key: 'b' },
  { to: '/topics', label: 'Topics', icon: Layers, key: 't' },
  { to: '/consumers', label: 'Consumers', icon: Users, key: 'c' },
  { to: '/messages', label: 'Messages', icon: MessageSquareText, key: 'm' },
] as const
