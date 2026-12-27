import React, { useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './styles.css'

function Metric({ label, value, colour = '' }) {
  return (
    <article className="metric">
      <p>{label}</p>
      <strong className={colour}>{typeof value === 'number' ? value.toLocaleString('en-GB', { maximumFractionDigits: 2 }) : value}</strong>
    </article>
  )
}

const initialConfig = { records: 100, duplicate_percent: 5, invalid_percent: 10, failure_percent: 5 }
const currency = new Intl.NumberFormat('en-GB', { style: 'currency', currency: 'GBP' })
const pageSize = 25

function App() {
  const [report, setReport] = useState(null)
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const [config, setConfig] = useState(initialConfig)
  const [eventPage, setEventPage] = useState(0)

  async function loadReport(run = false) {
    const custom = run === 'custom'
    setBusy(custom ? 'custom' : run ? 'running' : 'loading')
    setError('')

    try {
      const response = await fetch(
        custom ? '/api/pipeline/run' : run ? '/api/demo/run' : '/api/report',
        {
          method: run ? 'POST' : 'GET', cache: 'no-store',
          ...(custom ? { headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(config) } : {})
        }
      )

      if (response.status === 404 && !run) {
        setReport(null)
        return
      }

      if (!response.ok) {
        const detail = await response.json().catch(() => ({}))
        throw new Error(typeof detail.detail === 'string' ? detail.detail :
          response.status === 422 ? 'Check the pipeline configuration and try again.' : `Backend error: ${response.status}`)
      }

      setReport(await response.json())
      setEventPage(0)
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

  function updateConfig(name, value) {
    setConfig(previous => ({ ...previous, [name]: value === '' ? '' : Number(value) }))
  }

  function downloadReport() {
    const blob = new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' })
    const url = URL.createObjectURL(blob)
    const link = document.createElement('a')
    link.href = url
    link.download = `cloudphoenix-${report.run_id}.json`
    document.body.appendChild(link)
    link.click()
    link.remove()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  const percentFields = [
    ['duplicate_percent', 'Duplicate records (%)'],
    ['invalid_percent', 'Invalid records (%)'],
    ['failure_percent', 'Temporary failures (%)']
  ]
  const pageCount = Math.max(1, Math.ceil((report?.events.length || 0) / pageSize))
  const quarantinedPercentage = m?.total_records ? m.rejected_records / m.total_records * 100 : 0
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
          <a href="#configure">Custom pipeline</a>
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

        <section id="configure" className="panel configuration">
          <div className="configuration-heading">
            <div>
              <h2>Configure a pipeline run</h2>
              <p>Generate synthetic transactions and test data quality and recovery.</p>
            </div>
            <button type="button" className="secondary" disabled={!!busy}
              onClick={() => setConfig(initialConfig)}>Reset inputs</button>
          </div>
          <form onSubmit={event => { event.preventDefault(); loadReport('custom') }}>
            <div className="config-grid">
              <label>
                <span>Incoming records</span>
                <input type="number" min="100" max="10000" step="1" required
                  value={config.records} disabled={!!busy}
                  onChange={event => updateConfig('records', event.target.value)} />
              </label>
              {percentFields.map(([name, label]) => (
                <label key={name}>
                  <span>{label}</span>
                  <input type="number" min="0" max="30" step="1" required
                    value={config[name]} disabled={!!busy}
                    onChange={event => updateConfig(name, event.target.value)} />
                </label>
              ))}
            </div>
            <div className="configuration-actions">
              <p>100–10,000 records. Duplicate and invalid rates apply to inputs; temporary failures apply to valid records. Larger runs take longer.</p>
              <button className="primary" type="submit" disabled={!!busy}>
                {busy === 'custom' ? 'Processing…' : 'Run custom pipeline'}
              </button>
            </div>
          </form>
        </section>

        {busy === 'custom' && <div className="run-notice" role="status">Processing through simulated AWS services. {report ? 'The previous completed report remains visible until the new run finishes.' : 'Results will appear below when the run finishes.'}</div>}
        {error && <div className="error" role="alert">{error}</div>}

        {!report ? (
          <div className="panel">
            <h2>{busy ? 'Loading...' : 'No report available'}</h2>
            <p>Run the recovery demo or configure a custom pipeline to generate a report.</p>
          </div>
        ) : (
          <>
            <div className="statusbar">
              <span className={`status ${report.status.toLowerCase()}`}>
                {report.status}
              </span>
              <span>Last run: {new Date(report.timestamp).toLocaleString('en-GB')}</span>
              <span>Duration: {report.duration_seconds}s</span>
              <span>{report.mode === 'custom' ? 'Custom simulation' : 'Recovery demo'}</span>
              <button type="button" className="secondary report-download" onClick={downloadReport}>Download report</button>
            </div>

            <div className="metrics">
              <Metric label="Incoming records" value={m.total_records} />
              <Metric label="Delivered transactions" value={m.delivered_records} colour="green" />
              <Metric label="Quarantined records" value={m.rejected_records} colour="amber" />
              <Metric label="Recovered messages" value={m.recovered_messages} colour="green" />
            </div>

            {report.mode === 'custom' && (
              <div className="custom-results">
                <div className="metrics custom-metrics">
                  <Metric label="Recovered transactions" value={m.recovered_records} colour="green" />
                  <Metric label="Measured records/sec" value={m.records_per_second} />
                </div>
                <p className="run-summary">Run settings: {report.configuration.records.toLocaleString('en-GB')} inputs · {report.configuration.duplicate_percent}% duplicate · {report.configuration.invalid_percent}% invalid · {report.configuration.failure_percent}% valid records delayed. Throughput measures this local simulated run, including recovery and audit.</p>
              </div>
            )}
            <div className="columns">
              <section className="panel">
                <h2>Record reconciliation</h2>

                <div className="distribution" role="img" aria-label={`${m.delivered_records} delivered, ${m.rejected_records} quarantined`}>
                  <div className="delivered" style={{width: `${percentage}%`}} />
                  <div className="quarantined" style={{width: `${quarantinedPercentage}%`}} />
                </div>

                <div className="legend">
                  <span className="green">Delivered: {m.delivered_records}</span>
                  <span className="amber">Quarantined: {m.rejected_records}</span>
                </div>

                <h3>Failure breakdown</h3>

                {!Object.keys(report.failure_breakdown).length && <p>No rejected records.</p>}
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
                <Metric label="Replay writes prevented" value={m.duplicate_writes_prevented} colour="green" />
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
                    {report.events.slice(eventPage * pageSize, (eventPage + 1) * pageSize).map(event => (
                      <tr key={event.event_id}>
                        <td>{event.event_id}</td>
                        <td>{event.order_id}</td>
                        <td>{currency.format(event.amount)}</td>
                        <td>{event.currency}</td>
                        <td className="green">Delivered</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {report.events.length > pageSize && <div className="pagination">
                <span>Showing {eventPage * pageSize + 1}–{Math.min((eventPage + 1) * pageSize, report.events.length)} of {report.events.length.toLocaleString('en-GB')}</span>
                <button type="button" className="secondary" disabled={eventPage === 0} onClick={() => setEventPage(page => page - 1)}>Previous</button>
                <button type="button" className="secondary" disabled={eventPage >= pageCount - 1} onClick={() => setEventPage(page => page + 1)}>Next</button>
              </div>}
            </section>

            {report.rejected_events?.length > 0 && <section className="panel section">
              <h2>Quarantined records</h2>
              <p>First {Math.min(10, report.rejected_events.length)} of {report.rejected_events.length.toLocaleString('en-GB')} records. Download the report for the complete list.</p>
              <div className="table-wrapper">
                <table>
                  <thead><tr><th>Batch</th><th>Line</th><th>Reason</th><th>Raw transaction</th></tr></thead>
                  <tbody>{report.rejected_events.slice(0, 10).map((item, index) => <tr key={index}>
                    <td>{item.batch}</td><td>{item.line_number}</td><td className="amber">{item.error.replaceAll('_', ' ')}</td><td><code>{item.raw_data}</code></td>
                  </tr>)}</tbody>
                </table>
              </div>
            </section>}

            <footer>Run ID: {report.run_id}</footer>
          </>
        )}
      </main>
    </>
  )
}

createRoot(document.getElementById('root')).render(<App />)
