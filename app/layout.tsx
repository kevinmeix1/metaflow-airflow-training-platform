import type { Metadata, Viewport } from "next"
import { Inter, Geist_Mono } from "next/font/google"
import "./globals.css"

const inter = Inter({ subsets: ["latin"], variable: "--font-inter" })
const geistMono = Geist_Mono({ subsets: ["latin"], variable: "--font-mono-geist" })

export const metadata: Metadata = {
  title: "Training Orchestration — Metaflow + Airflow",
  description:
    "A friendly observability dashboard for partitioned model training: backfills, run health, model quality, capacity, and asset lineage.",
}

export const viewport: Viewport = {
  themeColor: "#0f1a17",
  width: "device-width",
  initialScale: 1,
}

export default function RootLayout({
  children,
}: {
  children: React.ReactNode
}) {
  return (
    <html lang="en" className={`bg-background ${inter.variable} ${geistMono.variable}`}>
      <body className="font-sans antialiased">{children}</body>
    </html>
  )
}
