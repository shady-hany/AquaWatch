(() => {
  const originalFetch = window.fetch.bind(window);
  const routes = new Set(['overview','pipes','anomalies','alerts','connections','connection-alerts','windows','reservoir','history']);
  window.fetch = async function(input, options) {
    const url = new URL(typeof input === 'string' ? input : input.url, location.href);
    if (!url.pathname.startsWith('/api/')) return originalFetch(input,options);
    const route=url.pathname.split('/').pop();
    const json = data => new Response(JSON.stringify(data), {headers:{'Content-Type':'application/json'}});
    if(route==='health') return json({status:'healthy',database:'recorded snapshot'});
    if(!routes.has(route)) return new Response('Unknown snapshot route',{status:404});
    let file=route;
    if(route==='history'){
      const pipe=url.searchParams.get('pipe_id')||'PIPE-007';
      if(!/^PIPE-0(?:0[1-9]|1[0-2])$/.test(pipe)) return new Response('Unknown pipe',{status:404});
      file='history-'+pipe;
    }
    const res=await originalFetch(new URL('./demo-data/'+file+'.json',location.href));
    if(!res.ok) return res;
    let data=await res.json();
    if(Array.isArray(data)){
      if(route==='reservoir' && data.length){
        const minutes=Number(url.searchParams.get('minutes')||720);
        const latest=Math.max(...data.map(r=>Date.parse(r.minute)).filter(Number.isFinite));
        data=data.filter(r=>Date.parse(r.minute)>=latest-minutes*60000);
      }
      const limit=Number(url.searchParams.get('limit'));
      if(limit>0) data=route==='history'?data.slice(-limit):data.slice(0,limit);
    }
    return json(data);
  };
  document.addEventListener('DOMContentLoaded',()=>{
    const notice=document.createElement('div');
    notice.textContent='Recorded simulation results - 5 December 2026 | Not a live connection';
    notice.style.cssText='padding:10px;text-align:center;background:#edf2f7;color:#334155;font:600 13px Segoe UI,Arial,sans-serif';
    document.body.prepend(notice);
  });
})();
