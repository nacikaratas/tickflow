import type { Metadata } from 'next';
import './globals.css';

export const metadata: Metadata = {
  title: 'tickflow',
  description: 'Real-time market data pipeline on TimescaleDB',
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
