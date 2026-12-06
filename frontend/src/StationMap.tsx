import {useEffect,useRef} from 'react'
import maplibregl from 'maplibre-gl'
import 'maplibre-gl/dist/maplibre-gl.css'
import type {Station} from './types'

export default function StationMap({stations}:{stations:Station[]}) {
  const host=useRef<HTMLDivElement>(null)
  useEffect(()=>{
    if(!host.current) return
    const map=new maplibregl.Map({container:host.current,center:[79,12],zoom:5,
      style:{version:8,sources:{land:{type:'geojson',data:'/land.geojson',attribution:'Natural Earth · public domain'}},
      layers:[{id:'water',type:'background',paint:{'background-color':'#102331'}},
        {id:'land',type:'fill',source:'land',paint:{'fill-color':'#263d46','fill-outline-color':'#67818a'}}]}})
    map.addControl(new maplibregl.NavigationControl(),'top-right')
    const bounds=new maplibregl.LngLatBounds()
    const grouped=new Map<string,Station[]>()
    for (const s of stations) {
      const key=s.longitude+','+s.latitude
      grouped.set(key,[...(grouped.get(key)??[]),s])
    }
    for (const group of grouped.values()) {
      const s=group[0], point:[number,number]=[s.longitude,s.latitude]
      const button=document.createElement('button')
      button.className='map-pin '+s.origin
      button.setAttribute('aria-label','Show '+s.site)
      const detail=document.createElement('div')
      group.forEach(row=>{const line=document.createElement('p');line.textContent=row.site+' · '+row.source+' · '+row.origin;detail.append(line)})
      new maplibregl.Marker({element:button}).setLngLat(point).setPopup(new maplibregl.Popup().setDOMContent(detail)).addTo(map)
      bounds.extend(point)
    }
    if(!bounds.isEmpty()) map.fitBounds(bounds,{padding:55,maxZoom:8,duration:0})
    return ()=>map.remove()
  },[stations])
  return <div className="station-map" ref={host} aria-label="Locations for the selected environmental data"/>
}
