import { Layers, MessageSquareText, Server, Users } from 'lucide-react'

/** `key` is the letter that follows `g` in the shortcut. */
export const navItems = [
  { page: 'brokers', label: 'Brokers', icon: Server, key: 'b' },
  { page: 'topics', label: 'Topics', icon: Layers, key: 't' },
  { page: 'consumers', label: 'Consumers', icon: Users, key: 'c' },
  { page: 'messages', label: 'Messages', icon: MessageSquareText, key: 'm' },
] as const
