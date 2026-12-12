import {useEffect,useState} from 'react'
import {api,date} from './types'

type RecordBody = {source?:string; severity?:string; expires?:string; event?:string; reason?:string; error_code?:string; kafka?:{topic:string;partition:number;offset:number}}
type Stored = {stored_at:string;payload:RecordBody;partition_id?:number;offset_id?:number;source?:string}
export default function Documents({alerts,refresh}:{alerts:boolean;refresh:number}) {
  const [rows,setRows]=useState<Stored[]>([]),[error,setError]=useState(''),[loading,setLoading]=useState(true)
  const [selected,setSelected]=useState<Stored|null>(null),[active,setActive]=useState(true)
  useEffect(()=>{
    const signal=new AbortController()
    setLoading(true);setError('');setSelected(null)
    api<Stored[]>(alerts?'official-alerts?active_only='+active:'quarantine',signal.signal)
      .then(setRows).catch(e=>{if(!signal.signal.aborted)setError(String(e))})
      .finally(()=>{if(!signal.signal.aborted)setLoading(false)})
    return ()=>signal.abort()
  },[alerts,refresh,active])
  return <section>{alerts&&<label><input type="checkbox" checked={active} onChange={e=>setActive(e.target.checked)}/> Show unexpired alerts</label>}
    {loading?<p role="status">Loading records…</p>:error?<p role="alert">{error}</p>:rows.length===0?<p>{alerts?'No matching upstream alerts have been ingested.':'No quarantined records have been stored.'}</p>:
    <div className="scroll"><table><thead><tr>{(alerts?['Agency product','Severity','Expires (UTC)','']:['Source','Error','Original Kafka position','']).map((v,i)=><th key={i}>{v}</th>)}</tr></thead>
    <tbody>{rows.map((r,i)=><tr key={i}>{alerts?<><td>{r.payload.event}</td><td>{r.payload.severity}</td><td>{r.payload.expires?date(r.payload.expires):'Unknown'}</td></>:<><td>{r.source??'Unknown'}</td><td>{r.payload.error_code}</td><td>{r.payload.kafka?.topic} · {r.payload.kafka?.partition} / {r.payload.kafka?.offset}</td></>}
    <td><button onClick={()=>setSelected(r)}>Inspect</button></td></tr>)}</tbody></table></div>}
    {selected&&<div className="detail"><div className="heading"><h2>{alerts?'Official upstream alert':'Quarantined input'}</h2><button onClick={()=>setSelected(null)}>Close</button></div><pre>{JSON.stringify(selected.payload,null,2)}</pre></div>}</section>
}
