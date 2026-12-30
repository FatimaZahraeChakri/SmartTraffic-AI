const paths = {
  grid:'<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  camera:'<rect x="3" y="6" width="13" height="12" rx="3"/><path d="m16 10 5-3v10l-5-3"/>',
  layers:'<path d="m12 3 9 5-9 5-9-5 9-5Zm-9 9 9 5 9-5M3 16l9 5 9-5"/>',
  chart:'<path d="M4 20V4m0 16h17M8 15l4-5 4 3 5-8"/>',
  activity:'<path d="M2 12h5l3-8 4 16 3-8h5"/>',
  workflow:'<rect x="3" y="3" width="7" height="6" rx="1.5"/><rect x="14" y="15" width="7" height="6" rx="1.5"/><path d="M6.5 9v6h7.5m3.5 0V6h-7.5"/>',
  flask:'<path d="M9 3h6m-5 0v7l-6 9a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2l-6-9V3M7 15h10"/>',
  external:'<path d="M13 4h7v7m0-7L9 15M10 5H5v15h15v-6"/>',
  refresh:'<path d="M20 7v5h-5M4 17v-5h5M5 9a8 8 0 0 1 14-2l1 5M4 12l1 5a8 8 0 0 0 14-2"/>',
  car:'<path d="m5 10 2-5h10l2 5 2 2v5H3v-5l2-2Zm0 0h14M6 17v3m12-3v3M6 14h2m8 0h2"/>',
  pulse:'<path d="M3 18h18M5 14l5-5 4 3 6-8"/>',
  gauge:'<path d="M4 18a9 9 0 1 1 16 0H4Zm8-4 4-5"/><circle cx="12" cy="14" r="1"/>',
  upload:'<path d="M12 16V4m-5 5 5-5 5 5M4 16v5h16v-5"/>',
  play:'<path d="m8 4 12 8-12 8V4Z"/>'
};
function icon(name){return '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'+(paths[name]||'')+'</svg>'}
document.querySelectorAll('[data-icon]').forEach(el=>{el.innerHTML=icon(el.dataset.icon)});
const $=id=>document.getElementById(id);
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>Number(n||0).toLocaleString('fr-FR');
const pct=n=>(Number(n||0)*100).toLocaleString('fr-FR',{maximumFractionDigits:1})+' %';
const labels={car:'Voitures',motorcycle:'Motos',bus:'Bus',truck:'Camions',low:'Faible',normal:'Normal',high:'Élevé',heavy:'Très dense',left_to_right:'Gauche vers droite',right_to_left:'Droite vers gauche',top_to_bottom:'Haut vers bas',bottom_to_top:'Bas vers haut',diagonal:'Diagonale',northbound:'Vers le haut',southbound:'Vers le bas'};
const label=k=>labels[k]||k||'Indisponible';
const date=v=>v?new Date(v).toLocaleString('fr-FR',{dateStyle:'short',timeStyle:'short'}):'—';
const empty=t=>'<div class="empty">'+esc(t)+'</div>';
let view='overview', selectedJob=null, chosenFile=null, overviewData=null, sampleAvailable=false, polling=false, lastJobSignature='';
function notice(message){$('notice').textContent=message||'';$('notice').classList.toggle('hidden',!message)}
async function api(path,options){
  const r=await fetch(path,options);
  const body=await r.json();
  if(!r.ok) throw new Error(body.error||('Erreur '+r.status));
  return body;
}
function navigate(next){
  view=next;
  document.querySelectorAll('.view').forEach(el=>el.classList.toggle('hidden',el.id!==next));
  document.querySelectorAll('[data-view]').forEach(el=>el.classList.toggle('active',el.dataset.view===next));
  $('crumb').textContent={overview:'Vue générale',vision:'Vision artificielle',bigdata:'Big Data'}[next];
  notice('');
  if(next==='vision') loadJobs();
  if(next==='bigdata') loadBigData();
  if(next==='overview') loadOverview();
}
document.querySelectorAll('[data-view]').forEach(el=>el.addEventListener('click',()=>navigate(el.dataset.view)));
$('refresh').onclick=()=>refresh();
function refresh(){
  if(view==='overview') loadOverview();
  else if(view==='vision') loadJobs();
  else loadBigData();
}
function kpi(name,value,sub,ic){
  return '<article class="kpi"><div class="kpi-top"><span class="kpi-label">'+esc(name)+'</span><span class="kpi-icon">'+icon(ic)+'</span></div><div class="kpi-value">'+esc(value)+'</div><p class="kpi-sub">'+esc(sub)+'</p></article>';
}
function trend(rows){
  if(!rows.length){$('trend').innerHTML=empty('Aucune observation historique publiée.');return}
  const w=600,h=195,left=38,right=12,top=12,bottom=30,plotW=w-left-right,plotH=h-top-bottom;
  const max=Math.max(1,...rows.map(r=>Number(r.total_vehicles)))*1.1;
  const points=rows.map((r,i)=>[left+i*plotW/Math.max(1,rows.length-1),top+plotH-Number(r.total_vehicles)/max*plotH]);
  const line=points.map(p=>p.join(',')).join(' ');
  const area=left+','+(top+plotH)+' '+line+' '+(left+plotW)+','+(top+plotH);
  let grid='';
  for(let i=0;i<=3;i++){const y=top+i*plotH/3;grid+='<line x1="'+left+'" y1="'+y+'" x2="'+(w-right)+'" y2="'+y+'" stroke="#e2e9f0"/><text x="'+(left-7)+'" y="'+(y+4)+'" text-anchor="end" fill="#738399" font-size="11">'+Math.round(max*(1-i/3))+'</text>'}
  let ticks='';
  [0,Math.floor((rows.length-1)/2),rows.length-1].forEach((i,j)=>{
    const x=points[i][0],t=new Date(rows[i].event_time).toLocaleString('fr-FR',{day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit'});
    ticks+='<text x="'+x+'" y="'+(h-5)+'" text-anchor="'+(j===0?'start':j===2?'end':'middle')+'" fill="#738399" font-size="11">'+esc(t)+'</text>';
  });
  $('trend').innerHTML='<svg role="img" aria-label="Évolution historique du nombre de véhicules" viewBox="0 0 '+w+' '+h+'" preserveAspectRatio="none"><defs><linearGradient id="fillTrend" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#39bca0" stop-opacity=".32"/><stop offset="1" stop-color="#39bca0" stop-opacity=".03"/></linearGradient></defs>'+grid+'<polygon points="'+area+'" fill="url(#fillTrend)"/><polyline points="'+line+'" fill="none" stroke="#078478" stroke-width="2.6" stroke-linejoin="round"/>'+ticks+'</svg>';
}
function categories(rows){
  const total=rows.reduce((a,r)=>a+Number(r.value),0);
  return rows.length?rows.map(r=>{
    const ratio=total?Number(r.value)/total*100:0;
    return '<div><div class="category-head"><span>'+esc(label(r.name))+'</span><span>'+fmt(r.value)+' · '+Math.round(ratio)+' %</span></div><div class="bar-track"><div class="bar-fill" style="width:'+ratio+'%"></div></div></div>';
  }).join(''):empty('Aucun passage vidéo publié.');
}
function renderOverview(d){
  overviewData=d;
  const latest=d.history.at(-1), forecast=d.predictions[0], pub=d.publication[0];
  $('publication').textContent=pub?'Publié le '+date(pub.published_at):'Aucune publication';
  $('kpis').innerHTML=[
    kpi('Passages vidéo',fmt(d.live_total),'Événements publiés · Kafka / Delta','car'),
    kpi('Catégories observées',fmt(d.categories.length),'Sur les passages publiés','layers'),
    kpi('Congestion historique',latest?label(latest.traffic_situation):'—','Dernier intervalle du CSV','gauge'),
    kpi('Prévision +15 min',forecast?label(forecast.predicted):'—','Dernière prédiction du test historique','pulse')
  ].join('');
  $('trend-count').textContent=fmt(d.history.length)+' intervalles';
  trend(d.history);$('categories').innerHTML=categories(d.categories);
  $('zones').innerHTML=d.zones.length?d.zones.map((r,i)=>'<div class="zone-row"><div><span class="rank">'+(i+1)+'</span>'+esc(r.name)+'</div><span>'+fmt(r.value)+' passages</span></div>').join(''):empty('Aucune caméra publiée.');
  $('forecast').innerHTML=d.predictions.slice(0,4).map(r=>'<div class="forecast-row"><div>'+esc(date(r.observation_time))+'</div><span class="status-chip '+(r.predicted==='high'||r.predicted==='heavy'?'warn':'')+'">'+esc(label(r.predicted))+'</span></div>').join('')||empty('Aucune prédiction publiée.');
}
async function loadOverview(){
  try{renderOverview(await api('/api/overview?period='+encodeURIComponent($('period').value)));if(view==='overview')notice('')}
  catch(e){if(view==='overview')notice('Données publiées indisponibles. Vérifiez PostgreSQL et le pipeline : '+e.message)}
}
$('period').onchange=()=>loadOverview();
function table(headers,rows){
  if(!rows.length)return empty('Aucune donnée disponible.');
  return '<table><thead><tr>'+headers.map(h=>'<th>'+esc(h)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(v=>'<td>'+esc(v)+'</td>').join('')+'</tr>').join('')+'</tbody></table>';
}
async function loadBigData(){
  try{
    const [d,delta]=await Promise.all([api('/api/overview'),api('/api/delta')]);
    $('delta').innerHTML=delta.map(r=>'<article class="delta-card"><div class="kicker">DELTA LAKE</div><h3>'+esc(r.layer)+'</h3><p class="muted">'+(r.available?'Table disponible · version '+(r.version??'—'):'Table absente')+'</p></article>').join('');
    $('sql-summary').innerHTML='<div class="zone-row"><span>Observations historiques</span><strong>'+fmt(d.history_total)+'</strong></div><div class="zone-row"><span>Passages vidéo publiés</span><strong>'+fmt(d.live_total)+'</strong></div><p class="chart-note">Dernière publication '+esc(d.publication[0]?date(d.publication[0].published_at):'indisponible')+'</p>';
    $('model-table').innerHTML=table(['Modèle','Accuracy','F1 macro','F1 high'],d.models.map(r=>[r.model,pct(r.accuracy),pct(r.f1_macro),pct(r.f1_high)]));
    $('prediction-table').innerHTML=table(['Observation','Réel','Prévu'],d.predictions.map(r=>[date(r.observation_time),label(r.actual),label(r.predicted)]));
  }catch(e){if(view==='bigdata')notice('Lecture du Lakehouse indisponible : '+e.message)}
  try{
    const k=await api('/api/kafka');
    $('kafka-state').textContent=fmt(k.end_offsets)+' messages dans le topic';
    $('events').innerHTML=table(['Horodatage','Caméra','Catégorie','Direction','Confiance'],k.events.map(r=>[date(r.timestamp_utc),r.camera_id,label(r.vehicle_class),r.direction,pct(r.confidence)]));
  }catch(e){$('kafka-state').textContent='Kafka indisponible';$('events').innerHTML=empty(e.message)}
}
function chooseFile(file){
  chosenFile=file||null;
  $('file-label').classList.toggle('hidden',!file);
  $('file-label').textContent=file?file.name+' · '+(file.size/1024/1024).toFixed(1)+' Mo':'';
  const video=$('preview');
  if(video.dataset.url)URL.revokeObjectURL(video.dataset.url);
  video.classList.toggle('hidden',!file);
  if(file){video.src=URL.createObjectURL(file);video.dataset.url=video.src}
  else{video.removeAttribute('src');delete video.dataset.url}
}
$('file-input').onchange=e=>chooseFile(e.target.files[0]);
['dragenter','dragover'].forEach(n=>$('dropzone').addEventListener(n,e=>{e.preventDefault();$('dropzone').classList.add('drag')}));
['dragleave','drop'].forEach(n=>$('dropzone').addEventListener(n,e=>{e.preventDefault();$('dropzone').classList.remove('drag')}));
$('dropzone').addEventListener('drop',e=>chooseFile(e.dataTransfer.files[0]));
function upload(file,camera){
  return new Promise((resolve,reject)=>{
    const xhr=new XMLHttpRequest();
    xhr.open('POST','/api/jobs?filename='+encodeURIComponent(file.name)+'&camera='+encodeURIComponent(camera)+'&mode='+encodeURIComponent($('counting-mode').value));
    xhr.upload.onprogress=e=>{if(e.lengthComputable)$('job-detail').innerHTML=empty('Importation '+Math.round(e.loaded/e.total*100)+' %')};
    xhr.onload=()=>{try{const b=JSON.parse(xhr.responseText);xhr.status<300?resolve(b):reject(new Error(b.error||'Importation impossible'))}catch(e){reject(e)}};
    xhr.onerror=()=>reject(new Error('Connexion interrompue.'));
    xhr.send(file);
  });
}
async function submit(sample){
  if(!sample&&!chosenFile){notice('Sélectionnez une vidéo avant de lancer l’analyse.');return}
  if(!$('camera').reportValidity())return;
  const camera=$('camera').value;
  $('analyze').disabled=$('sample').disabled=true;notice('');
  try{
    const job=sample?await api('/api/jobs/sample?camera='+encodeURIComponent(camera)+'&mode='+encodeURIComponent($('counting-mode').value),{method:'POST'}):await upload(chosenFile,camera);
    selectedJob=job.id;renderJob(job);await loadJobs();
  }catch(e){notice(e.message)}
  finally{$('analyze').disabled=$('sample').disabled=false}
}
$('vision-form').onsubmit=e=>{e.preventDefault();submit(false)};
$('sample').onclick=()=>submit(true);
const states={queued:'En attente',running:'Analyse en cours',publishing:'Publication',completed:'Terminé',partial:'Partiel',failed:'Échec',interrupted:'Interrompu',needs_configuration:'Configuration requise'};
function chip(s){return '<span class="status-chip '+(['failed','interrupted'].includes(s)?'error':s==='partial'?'warn':'')+'">'+esc(states[s]||s)+'</span>'}
const vehicleTypes=['car','motorcycle','bus','truck'];
const modeNames={automatic:'Automatique',automatic_fallback:'Repli automatique',manual:'Manuel',legacy:'Historique'};
function resultKpi(title,value,detail,id=''){
  return '<div class="result-kpi"><span>'+esc(title)+'</span><strong'+(id?' id="'+id+'"':'')+'>'+esc(value)+'</strong><small>'+esc(detail)+'</small></div>';
}
function vehicleBreakdown(counts,total){
  return vehicleTypes.map((key,i)=>{
    const n=Number(counts?.[key]||0), ratio=total>0?n/total:0;
    return '<div class="result-bar-row"><div><strong>'+esc(label(key))+'</strong><span>'+fmt(n)+' · '+pct(ratio)+'</span></div>'+
      '<div class="bar-track"><div class="bar-fill vehicle-color-'+i+'" style="width:'+Math.min(100,ratio*100)+'%"></div></div></div>';
  }).join('');
}
function directionBreakdown(counts,total){
  const rows=Object.entries(counts||{}).filter(([,n])=>Number(n)>0).sort((a,b)=>b[1]-a[1]);
  if(!rows.length)return '<p class="muted">Aucune direction observée pour le moment.</p>';
  return rows.map(([key,n])=>{
    const ratio=total>0?Number(n)/total:0;
    return '<div class="result-bar-row"><div><strong>'+esc(label(key))+'</strong><span>'+fmt(n)+' · '+pct(ratio)+'</span></div>'+
      '<div class="bar-track"><div class="bar-fill" style="width:'+Math.min(100,ratio*100)+'%"></div></div></div>';
  }).join('');
}
function dominantDirection(counts){
  const rows=Object.entries(counts||{}).filter(([,n])=>Number(n)>0).sort((a,b)=>b[1]-a[1]);
  if(!rows.length)return '—';
  if(rows.length>1&&Number(rows[0][1])===Number(rows[1][1]))return 'Ex æquo';
  return label(rows[0][0]);
}
function renderJob(j){
  if(j.status==='needs_configuration')openGateEditor(j);
  else closeGateEditor();
  const signature=JSON.stringify(j);
  if(signature===lastJobSignature)return;
  lastJobSignature=signature;
  const percent=j.total_frames?Math.min(100,Math.round((j.frame||0)/j.total_frames*100)):0;
  const active=['queued','running','publishing'].includes(j.status);
  const total=Number(j.event_count||0), stats=j.vision_stats||{};
  const mode=stats.counting_mode||(j.counting_mode==='auto'?'automatic':j.counting_mode)||'legacy';
  const modeKey=mode==='auto'?'automatic':mode;
  $('job-detail').className='';
  $('job-detail').innerHTML='<div class="zone-row"><strong>'+esc(j.filename)+'</strong>'+chip(j.status)+'</div>'+
    '<p class="muted">'+esc(j.stage)+' · '+esc(j.camera)+'</p>'+
    (active?'<div class="progress"><div style="width:'+percent+'%"></div></div><p class="muted">'+percent+' % des images traitées</p>':'')+
    '<div class="result-kpis">'+
      resultKpi('Total passages validés',fmt(total),'Passages comptabilisés')+
      resultKpi('Confiance moyenne','—','Sur les passages validés','result-confidence')+
      resultKpi('Direction dominante',dominantDirection(j.direction_counts),'Par nombre de passages','result-dominant')+
      resultKpi('Mode de comptage',modeNames[modeKey]||modeKey,modeKey)+
    '</div>'+
    '<div class="result-breakdowns"><section><h4>Véhicules par catégorie</h4><div id="result-vehicles">'+vehicleBreakdown(j.counts,total)+'</div></section>'+
    '<section><h4>Répartition par direction</h4><div id="result-directions">'+directionBreakdown(j.direction_counts,total)+'</div></section></div>'+
    '<section class="result-video"><h4>'+(j.annotated?'Vidéo annotée':'Vidéo source')+'</h4>'+
    '<div class="media-switch"><button class="secondary" data-media="source">Vidéo source</button>'+
    (j.annotated?'<button class="secondary" data-media="annotated">Vidéo annotée</button>':'')+'</div>'+
    '<video id="job-video" controls preload="none" src="/media/'+j.id+'/'+(j.annotated?'annotated':'source')+'"></video></section>'+
    (j.class_direction_counts?'<details class="event-detail"><summary>Catégories par direction</summary><div class="table-wrap">'+
      table(['Catégorie','Direction','Passages'],j.class_direction_counts.map(r=>[label(r.vehicle_class),label(r.direction),r.count]))+'</div></details>':'')+
    (stats.counting_config?'<button class="secondary" id="download-config">Exporter la configuration</button>':'')+
    (modeKey==='automatic_fallback'?'<p class="notice">Repli automatique par trajectoire. Les passages sont estimés à partir de mouvements confirmés, sans ligne commune.</p>':'')+
    (j.status==='needs_configuration'?'<button class="primary" id="resume-auto">Continuer automatiquement</button>':'')+
    (j.vision_done?'<div id="event-details"></div>':'')+
    '<details class="technical-details"><summary>Détails techniques (debug)</summary>'+
    '<div class="zone-row"><span>Détections YOLO</span><strong>'+(stats.yolo_detections==null?'—':fmt(stats.yolo_detections))+'</strong></div>'+
    '<div class="zone-row"><span>IDs ByteTrack</span><strong>'+(stats.unique_track_ids==null?'—':fmt(stats.unique_track_ids))+'</strong></div>'+
    '<div class="zone-row"><span>Boîtes suivies</span><strong>'+(stats.tracked_boxes==null?'—':fmt(stats.tracked_boxes))+'</strong></div></details>'+
    (j.error?'<p class="notice">'+esc(j.error)+'</p>':'')+
    (['partial','interrupted'].includes(j.status)&&j.vision_done?'<button class="secondary" id="retry-job">Relancer la publication</button>':'')+
    (j.video_warning?'<p class="notice">'+esc(j.video_warning)+'</p>':'')+
    (j.pipeline_done?'<p class="chart-note">Événements publiés dans Kafka et tableaux actualisés.</p>':'');
  document.querySelectorAll('[data-media]').forEach(button=>button.onclick=()=>{
    $('job-video').src='/media/'+j.id+'/'+button.dataset.media;
  });
  if($('download-config'))$('download-config').onclick=()=>downloadConfig(j.vision_stats.counting_config);
  if($('resume-auto'))$('resume-auto').onclick=async()=>{
    try{await api('/api/jobs/'+j.id+'/automatic',{method:'POST'});closeGateEditor();lastJobSignature='';await loadJobs()}
    catch(e){notice(e.message)}
  };
  if($('retry-job'))$('retry-job').onclick=async()=>{
    try{await api('/api/jobs/'+j.id+'/retry',{method:'POST'});await loadJobs()}
    catch(e){notice(e.message)}
  };
  if(j.vision_done)api('/api/jobs/'+j.id+'/events').then(d=>{
    if(! $('event-details')||selectedJob!==j.id)return;
    $('result-confidence').textContent=d.mean_confidence===null?'—':pct(d.mean_confidence);
    $('result-dominant').textContent=dominantDirection(d.direction_counts);
    $('result-vehicles').innerHTML=vehicleBreakdown(d.categories,d.total);
    $('result-directions').innerHTML=directionBreakdown(d.direction_counts,d.total);
    $('event-details').innerHTML=
      '<details class="event-detail"><summary>Voir les passages suivis</summary><div class="table-wrap">'+
      table(['Image','Catégorie','Direction','Confiance'],d.events.map(e=>[e.frame_index,label(e.vehicle_class),label(e.direction),pct(e.confidence)]))+'</div></details>';
  }).catch(()=>{});
}
async function loadJobs(){
  if(polling)return;polling=true;
  try{
    const b=await api('/api/jobs');sampleAvailable=b.sample_available;$('sample').classList.toggle('hidden',!sampleAvailable);
    $('jobs-list').innerHTML=b.jobs.length?b.jobs.map(j=>'<button class="job-row" data-job="'+j.id+'"><div><strong>'+esc(j.filename)+'</strong><small>'+esc(j.camera)+' · '+esc(date(j.created_at))+'</small></div>'+chip(j.status)+'</button>').join(''):empty('Aucune analyse locale pour le moment.');
    document.querySelectorAll('[data-job]').forEach(el=>el.onclick=()=>{selectedJob=el.dataset.job;loadJobs()});
    if(!selectedJob&&b.jobs.length)selectedJob=b.jobs[0].id;
    const current=b.jobs.find(j=>j.id===selectedJob);if(current)renderJob(current);
  }catch(e){if(view==='vision')notice(e.message)}
  finally{polling=false}
}
let editorId=null, gates=[], points=[], editorVideo=null, editorSettings={};
const canvas=$('gate-canvas'), ctx=canvas.getContext('2d');
function drawGates(){
  ctx.clearRect(0,0,canvas.width,canvas.height);
  ctx.fillStyle='#142238';ctx.fillRect(0,0,canvas.width,canvas.height);
  if(editorVideo&&editorVideo.readyState>=2)ctx.drawImage(editorVideo,0,0,canvas.width,canvas.height);
  function shape(pts,color,closed,name){
    if(!pts.length)return;
    ctx.strokeStyle=color;ctx.fillStyle=color;ctx.lineWidth=3;ctx.beginPath();
    pts.forEach(([x,y],i)=>{const a=x*canvas.width,b=y*canvas.height;i?ctx.lineTo(a,b):ctx.moveTo(a,b)});
    if(closed)ctx.closePath();ctx.stroke();
    pts.forEach(([x,y])=>{ctx.beginPath();ctx.arc(x*canvas.width,y*canvas.height,5,0,Math.PI*2);ctx.fill()});
    if(name){ctx.font='bold 18px sans-serif';ctx.fillText(name,pts[0][0]*canvas.width+8,pts[0][1]*canvas.height-8)}
  }
  gates.forEach(g=>shape(g.points,'#55e4bb',g.type==='zone',g.id));
  shape(points,'#ffcf62',false,'');
  $('gate-status').textContent=gates.length+' ligne(s) ou zone(s) enregistrée(s) · '+points.length+' point(s) en cours';
}
function closeGateEditor(){
  $('count-editor').classList.add('hidden');
  if(editorVideo){editorVideo.pause();editorVideo.removeAttribute('src');editorVideo=null}
  editorId=null;
}
function openGateEditor(job){
  if(editorId===job.id)return;
  closeGateEditor();editorId=job.id;gates=[];points=[];editorSettings={};
  if(job.calibration_report?.suggestions)gates=job.calibration_report.suggestions;
  $('count-editor').classList.remove('hidden');
  const video=document.createElement('video');editorVideo=video;
  video.muted=true;video.preload='auto';
  video.onloadedmetadata=()=>{
    if(editorVideo!==video)return;
    if(video.videoWidth&&video.videoHeight){
      const scale=Math.min(960/video.videoWidth,720/video.videoHeight);
      canvas.width=Math.max(1,Math.round(video.videoWidth*scale));
      canvas.height=Math.max(1,Math.round(video.videoHeight*scale));
    }
    if(Number.isFinite(video.duration))video.currentTime=video.duration*.25;
  };
  video.onseeked=()=>{if(editorVideo===video)drawGates()};
  video.onloadeddata=()=>{if(editorVideo===video)drawGates()};
  video.onerror=()=>{if(editorVideo===video)$('gate-status').textContent='Aperçu indisponible pour ce format. Essayez une vidéo MP4.'};
  video.src='/media/'+job.id+'/source';drawGates();
}
canvas.onclick=e=>{
  if(!editorId)return;
  const r=canvas.getBoundingClientRect();
  if($('gate-type').value==='line'&&points.length>=2)return;
  points.push([Math.max(0,Math.min(1,(e.clientX-r.left)/r.width)),Math.max(0,Math.min(1,(e.clientY-r.top)/r.height))]);drawGates();
};
$('gate-type').onchange=()=>{points=[];drawGates()};
$('add-gate').onclick=()=>{
  const type=$('gate-type').value;
  if(points.length<(type==='line'?2:3)){notice('Placez au moins '+(type==='line'?2:3)+' points.');return}
  let n=1;while(gates.some(g=>g.id==='gate_'+n))n++;
  gates.push({id:'gate_'+n,type,points});points=[];drawGates();notice('');
};
$('undo-point').onclick=()=>{if(points.length)points.pop();else if(gates.length)points=gates.pop().points;drawGates()};
$('clear-gates').onclick=()=>{gates=[];points=[];drawGates()};
function downloadConfig(config){
  const url=URL.createObjectURL(new Blob([JSON.stringify(config,null,2)],{type:'application/json'}));
  const a=document.createElement('a');a.href=url;a.download='smarttraffic-counting.json';a.click();URL.revokeObjectURL(url);
}
$('export-gates').onclick=()=>downloadConfig({gates,settings:editorSettings});
$('import-gates').onchange=async e=>{
  try{const data=JSON.parse(await e.target.files[0].text());if(!Array.isArray(data.gates))throw Error('Liste de lignes absente.');
    gates=data.gates;editorSettings=data.settings||{};points=[];drawGates();notice('');
  }catch(err){notice(err.message)}finally{e.target.value=''}
};
$('run-gates').onclick=async()=>{
  if(!editorId||!gates.length||points.length){notice('Ajoutez les lignes ou zones en cours avant de lancer.');return}
  try{await api('/api/jobs/'+editorId+'/configure',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({gates,settings:editorSettings})});
    closeGateEditor();lastJobSignature='';notice('');await loadJobs();
  }catch(e){notice(e.message)}
};
function tick(){$('clock').textContent=new Date().toLocaleString('fr-FR',{weekday:'short',day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'})}
tick();setInterval(tick,15000);
loadOverview();setInterval(()=>{if(view==='vision')loadJobs();else if(view==='overview')loadOverview();else loadBigData()},15000);
