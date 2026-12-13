import {lazy,Suspense,useEffect,useState} from 'react'
import {createRoot} from 'react-dom/client'
import {api,date,label} from './types'
import type {Overview,Source,Reading,EventPage,Station,Batch} from './types'
import Documents from './Documents'
import Replay from './Replay'
import Engineering from './Engineering'
import './style.css'
const StationMap=lazy(()=>import('./StationMap'))
const tabs=['Overview','Monitoring map','Event explorer','Sources','Quarantine','Official alerts','Replay studio','Batch history','Engineering'] as const
type Tab=typeof tabs[number]

function useData<T>(path:string, refresh:number) {
  const [result,set]=useState<{data?:T;error?:string}>({})
  useEffect(()=>{
    const controller=new AbortController()
    set({})
    api<T>(path,controller.signal).then(data=>set({data})).catch(e=>{if(!controller.signal.aborted)set({error:String(e)})})
    return ()=>controller.abort()
  },[path,refresh])
  return result
}
function State({err}:{err?:string}){return <p role="status">{err??'Loading records…'}</p>}
function Badge({value}:{value:string}){return <span className={'badge '+value}>{value}</span>}
function History({refresh}:{refresh:number}) {
  const {data,error}=useData<EventPage>('observations?source=open-meteo-history&site=chennai&kind=precipitation&limit=24',refresh)
  if(!data)return <State err={error}/>
  const rows=[...data.items].reverse()
  if(rows.length===0)return <p>No historical precipitation has been loaded.</p>
  const high=Math.max(1,...rows.map(x=>x.value))
  return <><div className="chart-caption"><b>{rows[0].site}</b> · {rows[0].event_time.slice(0,10)} UTC · reanalysis</div>
    <div className="bars" role="img" aria-label={'Hourly precipitation, peak '+high+' mm'}>{rows.map(row=><div key={row.event_id} title={date(row.event_time)+' · '+row.value+' mm'} style={{height:Math.max(1,100*row.value/high)+'%'}}/>)}</div>
    <div className="scale"><span>{rows[0].event_time.slice(11,16)} UTC</span><span>Peak {Math.max(...rows.map(x=>x.value))} mm</span><span>{rows[rows.length-1].event_time.slice(11,16)} UTC</span></div></>
}
function Sources({rows}:{rows:Source[]}){return <div className="scroll"><table><thead><tr>{['Dataset','Origin','Revisions','Last ingestion (UTC)'].map(x=><th key={x}>{x}</th>)}</tr></thead>
  <tbody>{rows.map(s=><tr key={s.source+s.origin}><td>{s.source}</td><td><Badge value={s.origin}/></td><td>{s.revisions}</td><td>{date(s.last_ingestion)}</td></tr>)}</tbody></table>{!rows.length&&<p>No source records yet.</p>}</div>}
function Events({refresh}:{refresh:number}) {
  const [origin,setOrigin]=useState(''),[offset,setOffset]=useState(0),[selected,select]=useState<Reading|null>(null)
  const q=new URLSearchParams({limit:'20',offset:String(offset)})
  if(origin)q.set('origin',origin)
  const {data,error}=useData<EventPage>('observations?'+q,refresh)
  return <section><div className="tools"><label>Origin <select value={origin} onChange={e=>{setOrigin(e.target.value);setOffset(0);select(null)}}><option value="">All origins</option>{['observed','forecast','reanalysis','synthetic'].map(x=><option key={x}>{x}</option>)}</select></label></div>
    {!data?<State err={error}/>:<><div className="scroll"><table><thead><tr>{['Valid time (UTC)','Location','Measurement','Value','Origin',''].map((x,i)=><th key={i}>{x}</th>)}</tr></thead><tbody>{data.items.map(r=><tr key={r.event_id}><td>{date(r.event_time)}</td><td>{r.site}</td><td>{label(r.kind)}</td><td>{r.value.toLocaleString(undefined,{maximumFractionDigits:4})} {r.unit}</td><td><Badge value={r.origin}/></td><td><button onClick={()=>select(r)}>Inspect</button></td></tr>)}</tbody></table></div>{!data.items.length&&<p>No matching events.</p>}
    <div className="tools"><button disabled={!offset} onClick={()=>{setOffset(Math.max(0,offset-20));select(null)}}>Previous</button><button disabled={data.next_offset===null} onClick={()=>{setOffset(data.next_offset!);select(null)}}>Next</button></div></>}
    {selected&&<div className="detail"><div className="heading"><h2>Event provenance</h2><button onClick={()=>select(null)}>Close</button></div><pre>{JSON.stringify(selected.payload,null,2)}</pre></div>}</section>
}
function App() {
  const [tab,setTab]=useState<Tab>('Overview'),[refresh,bump]=useState(0),[geo,setGeo]=useState('forecast')
  const overview=useData<Overview>('overview',refresh),sources=useData<Source[]>('sources',refresh),sites=useData<Station[]>('stations',refresh),runs=useData<Batch[]>('batches',refresh)
  const v=overview.data
  return <><header><div className="brand"><span className="mark">≋</span> HydraFlow</div><span className="context">Environmental data platform</span></header>
    <nav aria-label="Main navigation">{tabs.map(t=><button key={t} aria-current={tab===t?'page':undefined} onClick={()=>setTab(t)}>{t}</button>)}</nav>
    <main><div className="heading"><div><p className="overline">CONTROL CENTER</p><h1>{tab==='Overview'?'Platform overview':tab}</h1></div><button onClick={()=>bump(x=>x+1)}>↻ Refresh</button></div>
    {tab==='Overview'&&(!v?<State err={overview.error}/>:<><div className="metrics">{[['Real revisions',v.real_revisions],['Synthetic revisions',v.synthetic_revisions],['Source datasets',v.sources],['Observed stations',v.observed_stations]].map(([k,n])=><div key={k}><span>{k}</span><strong>{Number(n).toLocaleString()}</strong></div>)}</div>
    <div className="grid"><section><h2>Hourly precipitation</h2><History refresh={refresh}/></section><section><h2>Latest materialization</h2>{v.latest_batch?<dl><dt>Committed (UTC)</dt><dd>{date(v.latest_batch.finished)}</dd><dt>Served revisions</dt><dd>{v.latest_batch.observations}</dd><dt>Run ID</dt><dd className="mono">{v.latest_batch.id}</dd></dl>:<p>No committed batch yet.</p>}</section></div>
    <section><h2>Ingested datasets</h2>{sources.data?<Sources rows={sources.data}/>:<State err={sources.error}/>}</section></>)}
    {tab==='Sources'&&<section>{sources.data?<Sources rows={sources.data}/>:<State err={sources.error}/>}</section>}
    {tab==='Event explorer'&&<Events refresh={refresh}/>}
    {tab==='Monitoring map'&&<section><div className="tools"><label>Origin <select value={geo} onChange={e=>setGeo(e.target.value)}>{['forecast','observed','reanalysis','synthetic'].map(o=><option key={o}>{o}</option>)}</select></label></div>{sites.data?<><Suspense fallback={<State/>}><StationMap stations={sites.data.filter(s=>s.origin===geo)}/></Suspense><div className="site-list">{sites.data.filter(s=>s.origin===geo).map(s=><p key={s.source+s.site}><b>{s.site}</b> · {label(s.location_kind)} · {s.latitude.toFixed(3)}, {s.longitude.toFixed(3)} · {s.source}</p>)}</div></>:<State err={sites.error}/>}</section>}
    {(tab==='Quarantine'||tab==='Official alerts')&&<Documents alerts={tab==='Official alerts'} refresh={refresh}/>}
    {tab==='Replay studio'&&<Replay/>}
    {tab==='Batch history'&&<section>{runs.data?<div className="scroll"><table><thead><tr>{['Committed (UTC)','Rows','Silver snapshot','Gold snapshot'].map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>{runs.data.map(r=><tr key={r.id}><td>{date(r.finished)}</td><td>{r.observations}</td><td>{r.silver_snapshot}</td><td>{r.gold_snapshot}</td></tr>)}</tbody></table></div>:<State err={runs.error}/>}</section>}
    {tab==='Engineering'&&<Engineering refresh={refresh}/>}
    </main><footer>Environmental research and decision support only. HydraFlow has no official emergency warning authority.</footer></>
}
createRoot(document.getElementById('root')!).render(<App/>)
