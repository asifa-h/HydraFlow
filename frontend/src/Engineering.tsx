import {useEffect,useState} from 'react'
import type {ReactNode} from 'react'
import {api,date} from './types'

const panels = {engineering:'Performance',quality:'Data quality',lineage:'Lineage',cdc:'Change capture',satellite:'Satellite'}
type Panel = keyof typeof panels
type Run = {
  started:string; id:string; target:number; rate:number; uniqueRate:number; lag:number; p95:number
  recovery:number|null; drain:number|null; published:number; rejected:number; repeats:number
  duplicateInputs:number; rows:number; missing:number; extra:number
}
type Artifact = {
  artifact:string;version:string;compatible:string;breaking:string;optional_empty:string
  optional_default:string;validated_samples?:number;reader_checks?:string
}
type Storage = {objects:number;bytes:number;batches:{finished:string;archive_objects:number;archive_bytes:number;archive_rows:number;observations:number}[]}
type Performance = {
  storage: Storage|null; experiments:{state:string;runs:Run[]}
  registry:{state:string;checkedAt?:string;artifacts:Artifact[]}
}
type Dataset = {namespace:string;name:string}
type Job = {name:string;run:string;state:string;started?:string;inputs:Dataset[];outputs:Dataset[]}
type Report = {checked_at:string;report:{status:string;rows:number;batch:string;older_or_future:string[];checks:{name:string;passed:boolean;unexpected:number|null}[]}}
type Change = {topic:string;op:string;source:string;partition_id:number;offset_id:number;applied_at:string}
type Granule = {granule:string;start_utc:string;end_utc:string;cells:number;valid_cells:number;peak_rate_mm_h:number;area_mean_depth_mm:number}
type Result =
  | {panel:'engineering';data:Performance}
  | {panel:'quality';data:{state:string;reports:Report[]}}
  | {panel:'lineage';data:{state:string;jobs:Job[]}}
  | {panel:'cdc';data:{state:string;recent:Change[];last_poll?:string;slot?:{active:boolean;retained_bytes:number;wal_status:string}}}
  | {panel:'satellite';data:{state:string;items:Granule[]}}

const number=(n?:number|null)=>n==null?'—':n.toLocaleString('en-US',{maximumFractionDigits:3})
function Table({heads,rows}:{heads:string[];rows:ReactNode[][]}) {
  return <div className="scroll"><table><thead><tr>{heads.map(h=><th key={h}>{h}</th>)}</tr></thead>
    <tbody>{rows.map((row,i)=><tr key={i}>{row.map((item,j)=><td key={j}>{item??'—'}</td>)}</tr>)}</tbody></table></div>
}
function Title({name,state}:{name:string;state:string}) {
  return <div className="heading"><h2>{name}</h2><span className={'badge '+state}>{state}</span></div>
}
function PerformanceView({data:{experiments,registry,storage}}:{data:Performance}) {
  const runs=experiments.runs
  return <>
    <section><Title name="Streaming & recovery" state={experiments.state}/>
      {!runs.length?<p>{experiments.state==='degraded'?'The experiment report could not be read.':'No reconciled runs exported yet.'}</p>:<>
        <p>Isolated synthetic workloads · completed runs only · elapsed times in seconds. A dash indicates no recorded measurement.</p>
        <Table heads={['Start (UTC)','Target /s','Published /s','Unique /s','p95 (ms)','Peak lag','Recovery (s)','Drain (s)']}
          rows={runs.map(r=>[date(r.started),...[r.target,r.rate,r.uniqueRate,r.p95,r.lag,r.recovery,r.drain].map(number)])}/>
        <h3>Event reconciliation</h3>
        <Table heads={['Experiment','Published','Duplicate inputs','Rejected','Stream repeats','Final rows','Missing','Unexpected']}
          rows={runs.map(r=>[r.id,...[r.published,r.duplicateInputs,r.rejected,r.repeats,r.rows,r.missing,r.extra].map(number)])}/>
      </>}
    </section>
    <section><Title name="Schema compatibility" state={registry.state}/>
      {registry.checkedAt&&<p>Last successful verification · {date(registry.checkedAt)} UTC</p>}
      {!registry.artifacts.length?<p>{registry.state==='degraded'?'The compatibility report could not be read.':'No registry check recorded.'}</p>:
        <Table heads={['Contract','Version','Compatible','Breaking','Optional','With default','Samples','Reader tests']}
          rows={registry.artifacts.map(a=>[a.artifact,a.version,a.compatible,a.breaking,a.optional_empty,a.optional_default,number(a.validated_samples),
            a.reader_checks&&<details><summary>Results</summary>{a.reader_checks}</details>])}/>}
    </section>
    <section><Title name="Validated archive" state={storage?'operational':'unconfigured'}/>
      {storage?<><p>{number(storage.objects)} processed objects · {number(storage.bytes)} bytes in the publication ledger. Each batch shows newly read input.</p>
        {storage.batches.length?<Table heads={['Committed (UTC)','Objects','Bytes','Input rows','Total served']}
          rows={storage.batches.map(b=>[date(b.finished),...[b.archive_objects,b.archive_bytes,b.archive_rows,b.observations].map(number)])}/>:<p>No batch statistics recorded.</p>}</>:<p>Archive ledger unavailable.</p>}
    </section></>
}
function datasets(items:Dataset[]) {
  return items.length?items.map(d=><div key={d.namespace+d.name} title={d.namespace}>{d.name}</div>):'—'
}
function View({result}:{result:Result}) {
  switch(result.panel) {
    case 'engineering':return <PerformanceView data={result.data}/>
    case 'quality':return <section><Title name="Batch quality" state={result.data.state}/>
      {!result.data.reports.length?<p>No stored checks. Run the optional quality workflow to record a batch report.</p>:
      result.data.reports.map(({checked_at,report:r},i)=><details key={checked_at} open={!i}>
        <summary>{date(checked_at)} UTC · {r.status} · {number(r.rows)} rows · {r.checks.filter(c=>c.passed).length}/{r.checks.length} checks passed</summary>
        <p className="mono">{r.batch}</p>
        {!!r.older_or_future.length&&<p className="caution">Outside the freshness window · {r.older_or_future.join(', ')}</p>}
        <Table heads={['Expectation','Outcome','Unexpected rows']} rows={r.checks.map(c=>[c.name,c.passed?'Passed':'Failed',number(c.unexpected)])}/>
      </details>)}</section>
    case 'lineage':return <section><Title name="Marquez dataset lineage" state={result.data.state}/>
      {!result.data.jobs.length?<p>No jobs returned. Check the optional lineage profile and its namespace.</p>:<>
        <p>Latest known runs and reported job edges. A dash denotes missing metadata. Use Event explorer for source payloads.</p>
        <Table heads={['Input datasets','Job','Output datasets','Last run']}
          rows={result.data.jobs.map(j=>[datasets(j.inputs),<details><summary>{j.name}</summary><small>{j.run}</small></details>,datasets(j.outputs),
            <>{j.state??'Unknown'}<br/>{j.started&&date(j.started)+' UTC'}</>])}/></>}</section>
    case 'cdc': {
      const {state,slot,last_poll,recent}=result.data
      return <section><Title name="Debezium connector" state={state}/>
        {slot&&<p>Replication slot {slot.active?'active':'inactive'} · WAL {slot.wal_status} · {number(slot.retained_bytes)} retained bytes</p>}
        {last_poll&&<p>Last projection poll · {date(last_poll)} UTC</p>}
        {!recent.length?<p>No configuration changes recorded in this project.</p>:<Table heads={['Applied (UTC)','Topic','Operation','Source','Partition','Offset']}
          rows={recent.map(c=>[date(c.applied_at),c.topic,c.op,c.source,c.partition_id,c.offset_id])}/>}</section>
    }
    case 'satellite':return <section><Title name="IMERG precipitation estimates" state={result.data.state}/>
      {!result.data.items.length?<p>No real granules loaded. Import an authorized Earthdata file to view estimates. Test fixtures are excluded.</p>:
        <Table heads={['Granule','Start (UTC)','End (UTC)','Valid cells','Peak (mm/h)','Mean depth (mm)']}
          rows={result.data.items.map(g=>[g.granule,date(g.start_utc),date(g.end_utc),g.valid_cells+' / '+g.cells,number(g.peak_rate_mm_h),number(g.area_mean_depth_mm)])}/>}</section>
  }
}
function PanelView({panel}:{panel:Panel}) {
  const [result,set]=useState<Result>()
  const [error,fail]=useState('')
  useEffect(()=>{
    const controller=new AbortController()
    api<Result['data']>(panel,controller.signal).then(data=>set({panel,data} as Result)).catch(e=>{
      if(!controller.signal.aborted)fail(String(e))
    })
    return ()=>controller.abort()
  },[panel])
  if(error)return <section role="alert"><Title name={panels[panel]} state={/401|403/.test(error)?'authentication required':/501/.test(error)?'unsupported':'degraded'}/>{error} · Refresh to retry.</section>
  return result?<View result={result}/>:<p role="status">Loading {panels[panel]}…</p>
}
export default function Engineering({refresh}:{refresh:number}) {
  const [panel,select]=useState<Panel>('engineering')
  return <div className="engineering"><div className="tools" role="group" aria-label="Engineering views">
    {(Object.keys(panels) as Panel[]).map(p=><button key={p} aria-pressed={panel===p} onClick={()=>select(p)}>{panels[p]}</button>)}
    </div><PanelView key={panel+refresh} panel={panel}/></div>
}
