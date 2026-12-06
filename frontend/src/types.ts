export type Origin = 'observed' | 'forecast' | 'reanalysis' | 'synthetic'
export type Batch = {id:string; finished:string; observations:number; silver_snapshot:string|number; gold_snapshot:string|number}
export type Overview = {revisions:number; real_revisions:number; synthetic_revisions:number; sources:number; observed_stations:number; latest_ingestion:string|null; latest_batch:Batch|null}
export type Source = {source:string; origin:Origin; revisions:number; last_ingestion:string; first_valid:string; last_valid:string}
export type Station = {site:string; source:string; origin:Origin; latitude:number; longitude:number; location_kind:string; revisions:number; last_valid:string}
export type Reading = {event_id:string; site:string; source:string; origin:Origin; kind:string; value:number; unit:string; event_time:string; received:string; payload:Record<string,unknown>}
export type EventPage = {items:Reading[]; next_offset:number|null}
export async function api<T>(path:string, signal?:AbortSignal):Promise<T> {
  const response = await fetch('/api/v1/'+path,{signal})
  if (!response.ok) throw new Error('Request failed ('+response.status+')')
  return response.json()
}
export const date = (v:string) => new Date(v).toLocaleString('en-GB',{timeZone:'UTC',hour12:false})
export const label = (v:string) => v.replaceAll('_',' ')
