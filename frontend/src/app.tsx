import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, Navigate, Route, Routes } from 'react-router'
import { AppShell } from '@/components/app-shell'
import { Page } from '@/components/page'
import { BrokersPage } from '@/features/brokers/brokers-page'
import { ConsumersPage } from '@/features/consumers/consumers-page'
import { MessagesPage } from '@/features/messages/messages-page'
import { TopicsPage } from '@/features/topics/topics-page'

function NotFoundPage() {
  return (
    <Page title="Page not found">
      <p className="text-muted-foreground">
        Nothing lives at this address.{' '}
        <Link to="/topics" className="text-foreground underline underline-offset-4">
          Go to topics
        </Link>
      </p>
    </Page>
  )
}

/** Needs a router around it. */
export function App() {
  const [queryClient] = useState(() => new QueryClient())
  return (
    <QueryClientProvider client={queryClient}>
      <Routes>
        <Route element={<AppShell />}>
          <Route index element={<Navigate to="/brokers" replace />} />
          <Route path="brokers" element={<BrokersPage />} />
          <Route path="topics" element={<TopicsPage />} />
          <Route path="consumers" element={<ConsumersPage />} />
          <Route path="messages" element={<MessagesPage />} />
          <Route path="*" element={<NotFoundPage />} />
        </Route>
      </Routes>
    </QueryClientProvider>
  )
}
