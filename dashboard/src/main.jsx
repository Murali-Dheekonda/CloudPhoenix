import React, { useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './styles.css'

function Metric({ label, value, colour = '' }) {
  return (
    <article className="metric">
      <p>{label}</p>
      <strong className={colour}>{value}</strong>
    </article>
  )
}

function App() {
  const [report, setReport] = useState(null)
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')

  async function loadReport(run = false) {
    setBusy(run ? 'running' : 'loading')
    setError('')

    try {
      const response = await fetch(
        run ? '/api/demo/run' : '/api/report',
        { method: run ? 'POST' : 'GET', cache: 'no-store' }
      )

      if (response.status === 404 && !run) {
        setReport(null)
        return
      }

      if (!response.ok) {
        throw new Error(`Backend error: ${response.status}`)
      }

      setReport(await response.json())
    } catch (err) {
      setError(err.message)
    } finally {
      setBusy('')
    }
  }

  useEffect(() => {
    loadReport()
  }, [])

  const m = report?.metrics

  const percentage = m?.total_records
    ? m.delivered_records / m.total_records * 100
    : 0

  return (
    <>
      <header>
        <div className="brand">
          <div className="logo">CP</div>
          <div>
            <strong>CloudPhoenix</strong>
            <small>Operations Console</small>
          </div>
        </div>

        <nav>
          <a href="#overview">Overview</a>
          <a href="#recovery">Recovery</a>
          <a href="#events">Events</a>
        </nav>
      </header>

      <main id="overview">
        <div className="hero">
          <div>
            <span className="environment">LOCAL AWS SIMULATION</span>
            <h1>Pipeline observability</h1>
            <p>Data reliability, automated recovery and integrity monitoring.</p>
          </div>

          <div className="actions">
            <button className="secondary" disabled={!!busy}
              onClick={() => loadReport()}>
              Refresh
            </button>

            <button className="primary" disabled={!!busy}
              onClick={() => loadReport(true)}>
              {busy === 'running' ? 'Executing...' : 'Run recovery demo'}
            </button>
          </div>
        </div>

        {error && <div className="error" role="alert">{error}</div>}

        {!report ? (
          <div className="panel">
            <h2>{busy ? 'Loading...' : 'No report available'}</h2>
            <p>Run the recovery demo to generate a pipeline report.</p>
          </div>
        ) : (
          <>
            <div className="statusbar">
              <span className={`status ${report.status.toLowerCase()}`}>
                {report.status}
              </span>
              <span>Last run: {new Date(report.timestamp).toLocaleString('en-GB')}</span>
              <span>Duration: {report.duration_seconds}s</span>
            </div>

            <div className="metrics">
              <Metric label="Incoming records" value={m.total_records} />
              <Metric label="Delivered transactions" value={m.delivered_records} colour="green" />
              <Metric label="Quarantined records" value={m.rejected_records} colour="amber" />
              <Metric label="Recovered messages" value={m.recovered_messages} colour="green" />
            </div>

            <div className="columns">
              <section className="panel">
                <h2>Record reconciliation</h2>

                <div className="distribution">
                  <div className="delivered" style={{width: `${percentage}%`}} />
                </div>

                <div className="legend">
                  <span className="green">Delivered: {m.delivered_records}</span>
                  <span className="amber">Quarantined: {m.rejected_records}</span>
                </div>

                <h3>Failure breakdown</h3>

                {Object.entries(report.failure_breakdown).map(([name, value]) => (
                  <div className="data-row" key={name}>
                    <span>{name.replaceAll('_', ' ')}</span>
                    <strong>{value}</strong>
                  </div>
                ))}
              </section>

              <section className="panel">
                <h2>Integrity checks</h2>

                {Object.entries(report.integrity_checks).map(([name, passed]) => (
                  <div className="data-row" key={name}>
                    <span>{name.replaceAll('_', ' ')}</span>
                    <strong className={passed ? 'green' : 'red'}>
                      {passed ? 'PASS' : 'FAIL'}
                    </strong>
                  </div>
                ))}
              </section>
            </div>

            <section id="recovery" className="section">
              <h2>Failure and recovery operations</h2>

              <div className="metrics recovery-metrics">
                <Metric label="Failed attempts" value={m.failed_attempts} colour="amber" />
                <Metric label="Duplicate writes prevented" value={m.duplicate_writes_prevented} colour="green" />
                <Metric label="Dead-letter queue transfers" value={m.dlq_transfers} />
              </div>

              <div className="panel">
                <h2>Execution timeline</h2>

                {report.timeline.map((item, index) => (
                  <div className="timeline-item" key={index}>
                    <div className={`dot ${item.status.toLowerCase()}`} />

                    <div>
                      <strong>{item.stage}</strong>
                      <p>{item.detail}</p>
                    </div>

                    <time>
                      {new Date(item.timestamp).toLocaleTimeString('en-GB')}
                    </time>
                  </div>
                ))}
              </div>
            </section>

            <section className="panel" id="events">
              <h2>Delivered events</h2>

              <div className="table-wrapper">
                <table>
                  <thead>
                    <tr>
                      <th>Event ID</th>
                      <th>Order ID</th>
                      <th>Amount</th>
                      <th>Currency</th>
                      <th>Status</th>
                    </tr>
                  </thead>

                  <tbody>
                    {report.events.map(event => (
                      <tr key={event.event_id}>
                        <td>{event.event_id}</td>
                        <td>{event.order_id}</td>
                        <td>{new Intl.NumberFormat('en-GB', {
                          style: 'currency',
                          currency: 'GBP'
                        }).format(event.amount)}</td>
                        <td>{event.currency}</td>
                        <td className="green">Delivered</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>

            <footer>Run ID: {report.run_id}</footer>
          </>
        )}
      </main>
    </>
  )
}

createRoot(document.getElementById('root')).render(<App />)
