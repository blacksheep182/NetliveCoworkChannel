'use strict';
(() => {
  const $ = id => document.getElementById(id);
  const mobileShell = document.querySelector('[data-mobile-channel]');
  const conversationVisible = () => !mobileShell || mobileShell.dataset.view === 'conversation';
  const sessionLocation = mobileShell ? '会话列表' : '左侧';
  let mobileTarget = null;
  if(mobileShell&&!globalThis.crypto?.randomUUID){
    $('welcome-note').textContent='请通过 HTTPS 打开手机工作台，再连接 CoWork。';
    return;
  }
  function randomId() {
    if (globalThis.crypto?.randomUUID) return globalThis.crypto.randomUUID();
    const b = new Uint8Array(16);
    if (globalThis.crypto?.getRandomValues) globalThis.crypto.getRandomValues(b);
    else for (let i = 0; i < 16; i++) b[i] = Math.floor(Math.random() * 256);
    b[6] = (b[6] & 0x0f) | 0x40; b[8] = (b[8] & 0x3f) | 0x80;
    const h = [...b].map(x => x.toString(16).padStart(2, '0')).join('');
    return `${h.slice(0,8)}-${h.slice(8,12)}-${h.slice(12,16)}-${h.slice(16,20)}-${h.slice(20)}`;
  }
  // A fresh tab gets a fresh scope; a reload recovers this tab's existing scope.
  const reload=performance.getEntriesByType('navigation')[0]?.type==='reload';
  const viewId=reload&&sessionStorage.getItem('channel-view')||randomId();
  sessionStorage.setItem('channel-view',viewId);
  let restoredNavigation=null;
  try{const saved=JSON.parse(sessionStorage.getItem('channel-navigation'));if(saved?.viewId===viewId)restoredNavigation=saved;}catch(_){}
  const state = {entry:'',token:'',generation:0,after:0,stream:'',timer:null,online:false,connecting:false,busy:false,
    viewId,workspaces:[],workspace:null,selectionRevision:0,navigationPending:restoredNavigation,navigationChecking:false,
    selected:null,sessions:[],nextCursor:null,catalogReady:false,conversations:new Map(),pending:null,resumePending:null,
    inboxCursor:null,consumerRef:null,gap:null,notifications:new Map(),noticeReadPending:new Set(),completions:new Map(),seen:new Set(),deliveries:[],failures:0,lastStatusCheck:0,lastCatalogCheck:0};
  const show = (id,text,error=false) => {$(id).textContent=text;$(id).classList.toggle('error',error);};
  const session = ref => state.sessions.find(s=>s.targetRef===ref);
  const needsWorkspace = () => state.online&&state.catalogReady&&!state.workspace&&state.workspaces.length>0;
  const creatingSession = () => state.navigationPending?.kind==='create';
  const creatableWorkspaces = () => state.workspaces.filter(workspace=>workspace.canCreate===true);
  function conversation(ref) {
    if (!state.conversations.has(ref)) state.conversations.set(ref,{draft:'',cards:[],unread:0,
      interactions:new Map(),readPending:new Set(),historyLoaded:false,historyLoading:false,historyCursor:null,historyError:null,historyDenied:false});
    return state.conversations.get(ref);
  }
  function notice(text) {show('notice',text);$('notice').hidden=!text;}
  function connection(text,error=false) {show('connection',text,error);show('connection-feedback',text,error);}
  const labels = {idle:'空闲',running:'正在运行',waiting:'等待人工交互',completed:'本轮已完成',failed:'本轮失败',cancelled:'本轮已取消',interrupted:'执行已中断',unknown:'状态未知'};
  function executionLabel(execution) {
    return ({SUCCEEDED:'已就绪',COMPLETED:'已就绪',FINISHED:'已就绪',PAUSED:'已就绪',CANCELED:'已就绪',CANCELLED:'已就绪',
      PAUSED_HITL:'等待输入',RUNNING:'运行中',INTERRUPTED:'失败',FAILED:'失败'})[execution?.rawStatus]||labels[execution?.status]||'状态未知';
  }
  function executionHint() {
    if(state.navigationChecking) return '正在核对当前选择…';
    if(state.navigationPending) return creatingSession()?'新建结果尚未确认，请查询原请求。':'切换结果尚未确认，请查询原请求。';
    if(needsWorkspace()) return '请先选择工作空间，再选择会话。';
    if(!state.selected) return `请从${sessionLocation}选择一个已授权会话。`;
    if(mobileShell&&!state.online) return '连接已中断，可返回会话列表重新连接。';
    const execution=session(state.selected)?.execution;
    if(!execution||!Number.isFinite(Date.parse(execution.observedAt))) return '尚未取得后端执行状态，请刷新状态后再发送。';
    if(Date.now()-Date.parse(execution.observedAt)>30000) return '后端执行状态已过期，正在重新同步。';
    if(execution.input) {
      if(execution.input.allowed) return '';
      return ({running:'会话正在运行，请等待本轮完成。',interaction_required:'等待处理待办 · 请在下方完成审批或问题响应，再继续对话。',
        resume_required:'执行已中断，可点击「恢复会话」继续。',terminated:'会话执行容器已终止，无法继续发送。'})[execution.input.reason]||'输入状态暂不可用，请刷新状态。';
    }
    if(['idle','completed','failed','cancelled'].includes(execution.status)) return '';
    return ({waiting:'后端未提供续聊能力，请更新后端后刷新状态。',running:'会话正在运行，请等待本轮完成。',
      interrupted:'执行已中断，可点击「恢复会话」继续。'})[execution.status]||'后端执行状态未知，请重新查询。';
  }
  function canResume(execution) {
    return !!(execution&&(execution.input?.reason==='resume_required'||(!execution.input&&execution.status==='interrupted')));
  }
  function controls() {
    for(const view of state.conversations.values())for(const card of view.interactions.values())interactionControls(card);
    $('workspace').disabled=!state.online||state.busy||!!state.pending||!!state.navigationPending||state.navigationChecking;
    for(const button of $('task-notifications').querySelectorAll('[data-source-navigation]'))button.disabled=$('workspace').disabled;
    $('navigation-check').hidden=!state.navigationPending;
    $('navigation-check').disabled=!state.online||state.busy;
    $('navigation-check').textContent=creatingSession()?'查询新建结果':'查询切换结果';
    $('send').disabled=!state.online||state.busy||!!state.pending||!!executionHint();
    $('text').disabled=!state.online||!state.selected;
    $('text').placeholder=state.selected?'发送消息…':`先从${sessionLocation}选择会话`;
    $('refresh').disabled=!state.online||state.busy;
    $('check').disabled=!state.online||!state.selected||state.busy;
    $('search').disabled=!state.online;
    $('more-sessions').disabled=!state.online||state.busy;
    $('connection-settings').disabled=state.connecting||state.busy||!!state.pending||!!state.navigationPending;
    $('connect').disabled=state.connecting||state.busy||!!state.pending;
    for(const button of $('session-list').querySelectorAll('button')) button.disabled=state.busy||!!state.pending||!!state.navigationPending||state.navigationChecking||!session(button.dataset.target)?.available;
    const actual=session(state.selected),execution=actual?.execution,hint=executionHint();
    const resumeBtn=$('resume');
    if(resumeBtn){
      const pendingResume=state.resumePending&&state.resumePending.ref===state.selected;
      resumeBtn.hidden=!(state.online&&state.selected&&(pendingResume||canResume(execution)));
      resumeBtn.textContent=pendingResume?'核对恢复结果':'恢复会话';
      resumeBtn.disabled=!state.online||state.busy||!!state.pending||!!state.navigationPending||state.navigationChecking||!state.selected;
    }
    show('current',actual?.label||'选择一个会话');
    show('execution-status',hint||`${execution.input?.mode==='continue'?'已就绪 · 继续当前任务':execution.input?.mode==='deferred'?'提交后将等待子任务':executionLabel(execution)} · 更新于 ${new Date(execution.observedAt).toLocaleTimeString()}`,Boolean(mobileShell&&state.selected&&!state.online));
    $('execution-status').classList.toggle('waiting',execution?.status==='waiting'&&!execution?.input?.allowed);
    if(mobileShell){
      mobileShell.toggleAttribute('data-channel-online',state.online);
      mobileShell.toggleAttribute('data-channel-catalog',state.catalogReady);
      $('open-connection').disabled=$('connection-settings').disabled;
      $('new-session').disabled=!state.catalogReady||$('workspace').disabled;
      $('create-submit').disabled=$('new-session').disabled;
      $('create-workspace').disabled=creatingSession();
      $('create-prompt').disabled=creatingSession();
      $('create-check').hidden=!creatingSession();
      $('create-check').disabled=$('navigation-check').disabled;
    }
  }
  function renderSessions() {
    const filter=$('search').value.trim().toLocaleLowerCase();
    const focused=mobileShell&&$('session-list').contains(document.activeElement)?document.activeElement.dataset.target:null;
    const buttons=state.sessions.filter(s=>s.label.toLocaleLowerCase().includes(filter)).map(s=>{
      const button=document.createElement('button');button.type='button';button.className='session';button.dataset.target=s.targetRef;
      button.setAttribute('aria-current',String(s.targetRef===state.selected));button.setAttribute('aria-label',s.label);
      const name=document.createElement('span');name.className='session-name';name.textContent=s.label;
      const meta=document.createElement('span');meta.className='session-state';
      const unread=state.conversations.get(s.targetRef)?.unread||0;
      meta.textContent=!s.available?'暂不可用':unread?`${unread} 条新消息`:s.execution?executionLabel(s.execution):'已授权';
      button.append(name,meta);button.addEventListener('click',()=>action(()=>selectSession(s.targetRef)));
      return button;
    });
    $('session-list').replaceChildren(...buttons);
    if(!buttons.length){const empty=document.createElement('p');empty.className='hint';empty.textContent=needsWorkspace()?'请先选择工作空间':filter?'没有匹配的会话':state.catalogReady?'暂无已授权会话':'连接后加载会话';$('session-list').append(empty);}
    show('session-count',needsWorkspace()?`已授权 ${state.workspaces.length} 个工作空间 · 请选择`:state.catalogReady?`${state.workspace?'当前工作空间 · ':''}已授权 ${state.sessions.length} 个会话${state.nextCursor?' · 还有更多':''}`:'连接后显示已授权会话');
    $('more-sessions').hidden=!state.nextCursor;controls();
    if(focused)buttons.find(button=>button.dataset.target===focused&&!button.disabled)?.focus({preventScroll:true});
  }
  function renderConversation() {
    if(mobileShell&&mobileTarget!==state.selected){
      mobileTarget=state.selected;
      mobileShell.dataset.view=state.selected?'conversation':'catalog';
    }
    refreshCompletions();
    const current=state.selected?conversation(state.selected):null;
    if(current&&conversationVisible())current.unread=0;
    $('log').replaceChildren(...(current?.cards.map(card=>card.box)||[]));
    $('empty').hidden=!!current?.cards.length;
    show('empty-title',state.selected?'开始对话':needsWorkspace()?'选择一个工作空间':state.online?'选择一个会话':'与 CoWork 继续对话');
    show('empty-description',state.selected?'历史记录加载后会显示在这里，也可以发送新消息。':needsWorkspace()?
      `从${sessionLocation}选择工作空间，查看该空间内已授权的会话。`:state.catalogReady&&!state.sessions.length?
      '请在 CoWork 的“设置 → Channel 接入”中授权会话，然后刷新。':`从${sessionLocation}选择已授权的真实会话，消息将发送到该会话。`);
    $('text').value=current?.draft||'';show('status',mobileShell?'':'消息发送到当前选择的会话。');renderSessions();renderHistory();
  }
  function renderSources(sources) {
    if(!Array.isArray(sources)||!sources.length)return null;
    const valid=[];
    for(const entry of sources){
      if(!entry||typeof entry.url!=='string')continue;
      try{
        const parsed=new URL(entry.url);
        if(parsed.protocol!=='http:'&&parsed.protocol!=='https:')continue;
        valid.push({href:parsed.href,title:(typeof entry.title==='string'&&entry.title.trim())||entry.domain||parsed.hostname,
          domain:(typeof entry.domain==='string'&&entry.domain.trim())||parsed.hostname});
      }catch(_){}
    }
    if(!valid.length)return null;
    const details=document.createElement('details');details.className='message-sources';
    const summary=document.createElement('summary');summary.textContent=`网页来源（${valid.length}）`;
    const list=document.createElement('ul');list.className='source-list';
    for(const s of valid){
      const li=document.createElement('li');
      const link=document.createElement('a');link.href=s.href;link.target='_blank';link.rel='noopener noreferrer';link.textContent=s.title;
      const domain=document.createElement('span');domain.className='source-domain';domain.textContent=s.domain;
      li.append(link,domain);list.append(li);
    }
    details.append(summary,list);
    return details;
  }
  function item(ref,metaText,text,user=false,messageRef=null,quiet=false,sources=null) {
    const box=document.createElement('article');box.className='item'+(user?' user':'');
    const meta=document.createElement('div');meta.className='meta';meta.textContent=metaText;
    const body=document.createElement('div');body.className='body';body.textContent=text;box.append(meta,body);
    const sourcesBlock=renderSources(sources);if(sourcesBlock)box.append(sourcesBlock);
    const card={box,meta,body,messageRef},view=conversation(ref);view.cards.push(card);

    if(ref===state.selected){$('empty').hidden=true;$('log').append(box);}
    if(ref===state.selected&&conversationVisible())$('conversation').scrollTop=$('conversation').scrollHeight;
    else if(!quiet)view.unread++;
    return card;
  }
  function renderHistory() {
    const view=state.selected?conversation(state.selected):null;
    $('history-controls').hidden=!view;
    if(!view){$('log').setAttribute('aria-busy','false');return;}
    show('history-status',view.historyLoading?'正在加载聊天记录…':view.historyError||
      (view.historyLoaded?(view.historyCursor?'向上加载更早的聊天记录。':'已加载到最早的聊天记录。'):''),!!view.historyError);
    $('history-more').hidden=!view.historyCursor||!!view.historyError;
    $('history-more').disabled=view.historyLoading;
    $('history-retry').hidden=!view.historyError||view.historyDenied;
    $('history-retry').disabled=view.historyLoading;
    $('log').setAttribute('aria-busy',String(view.historyLoading));
  }
  async function loadHistory(ref=state.selected,older=false) {
    if(!ref||!session(ref)?.available)return;
    const view=conversation(ref),generation=state.generation;
    if(view.historyLoading)return;
    view.historyLoading=true;view.historyError=null;if(state.selected===ref)renderHistory();
    const pane=$('conversation'),height=pane.scrollHeight,scroll=pane.scrollTop;
    try {
      const result=await request('sessions/history',{targetRef:ref,limit:20,...(older&&view.historyCursor?{cursor:view.historyCursor}:{})},generation);
      if(result.targetRef!==ref||!Array.isArray(result.items))throw new Error('聊天记录格式异常，请重试。');
      if(!session(ref)?.available)return;
      const previous=[...view.cards],known=new Set(previous.map(c=>c.messageRef).filter(Boolean)),added=[],alreadyLoaded=view.historyLoaded;
      view.historyLoaded=true;
      for(const message of result.items){
        if(!message.messageRef||known.has(message.messageRef))continue;
        known.add(message.messageRef);
        const caption=(message.role==='user'?'你':'CoWork')+' · '+new Date(message.createdAt).toLocaleString('zh-CN');
        added.push(item(ref,caption,message.text+
          (message.unsupportedContent?'\n[此消息包含图片或其他内容，请在 CoWork 查看。]':''),message.role==='user',message.messageRef,true,message.sources));
      }
      view.cards=older||!alreadyLoaded?[...added,...previous]:[...previous,...added];
      view.historyCursor=result.nextCursor||null;view.historyDenied=false;
      if(state.selected===ref){renderConversation();if(conversationVisible())pane.scrollTop=older?scroll+pane.scrollHeight-height:pane.scrollHeight;}
    } catch(error) {
      if(generation!==state.generation)return;
      view.historyDenied=error.status===401||error.status===403;
      if(error.status===400)view.historyCursor=null;
      view.historyError=error.status===401?'登录状态已失效，请重新登录 CoWork 并重新连接。':view.historyDenied?
        '当前入口或授权未开放历史正文；仍可查看获准的会话摘要。':error.status===400?
        '记录分页已失效，请重试重新加载。已有记录和草稿已保留。':'聊天记录加载失败，已有消息和草稿已保留，请重试。';
    } finally {view.historyLoading=false;if(generation===state.generation&&state.selected===ref)renderHistory();}
  }
  async function request(path,body,generation=state.generation) {
    if(generation!==state.generation)throw new Error('STALE_CONNECTION');
    const response=await fetch(`/web/${encodeURIComponent(state.entry)}/${path}`,{method:body?'POST':'GET',signal:AbortSignal.timeout(12000),
      headers:{Authorization:'Bearer '+state.token,...(body?{'Content-Type':'application/json'}:{})},...(body?{body:JSON.stringify(body)}:{})});
    const payload=await response.json();
    if(generation!==state.generation)throw new Error('STALE_CONNECTION');
    if(!response.ok){const error=new Error(response.status===401?'连接凭证失效，请重新连接。':payload.error?.message||`请求失败（HTTP ${response.status}），请稍后重试。`);error.status=response.status;throw error;}
    return payload;
  }
  async function navigationRequest(path,parameters,requestId=randomId()) {
    return request(path,{requestId,viewId:state.viewId,...parameters});
  }
  function applySelection(selection) {
    if(!selection||!Number.isSafeInteger(selection.revision))throw new Error('未取得服务端选择状态。');
    if(selection.revision<state.selectionRevision)throw new Error('选择结果已过期，请查询当前选择。');
    if(state.selected)conversation(state.selected).draft=$('text').value;
    state.workspace=selection.sessionWorkspaceRef||null;state.selected=selection.targetRef||null;state.selectionRevision=selection.revision;
  }
  async function navigationSnapshot() {
    const response=await navigationRequest('workspaces/query',{});
    if(response.status!=='completed'||response.result?.type!=='workspace.list')throw new Error(response.error?.message||'工作空间查询失败，请刷新。');
    state.workspaces=response.result.items;applySelection(response.result.selection);
    const placeholder=new Option('选择工作空间','');
    $('workspace').replaceChildren(placeholder,...state.workspaces.map(w=>new Option(w.label,w.sessionWorkspaceRef)));
    $('workspace').value=state.workspace||'';
  }
  function navigationStatus(text,error=false,creation=creatingSession()) {
    show('navigation-status',text,error);
    if(mobileShell&&creation)show('create-feedback',text,error);
  }
  function clearNavigation() {navigationStatus('');state.navigationPending=null;sessionStorage.removeItem('channel-navigation');}
  async function finishNavigation(response,reconcile=false) {
    const creation=creatingSession();
    if(response.status==='completed'||response.status==='rejected') {
      const error=response.error;
      const creationErrors={PERMISSION_DENIED:'此工作空间未开放会话创建。',AUTH_REQUIRED:'请先在 CoWork 登录，再从手机新建会话。',BINDING_CONFLICT:'当前选择已变化，请核对工作空间后再创建。'};
      const rejection=response.status==='rejected'?((creation&&creationErrors[error?.code])||error?.message||'请求未受理，请重试。'):null;
      const created=creation&&response.status==='completed'?response.result?.session:null;
      if(creation&&!rejection&&(response.result?.type!=='session.create'||!created?.targetRef))throw new Error('新建回执缺少会话信息。');
      let selection=response.result?.type==='session.select'?response.result:response.result?.selection;
      // A replay proves the write finished; a fresh lightweight read supplies today's selection.
      if(reconcile||rejection||selection?.revision<state.selectionRevision) {
        const current=await readOperation('selection/query',{});
        if(current.status!=='completed'||current.result?.type!=='selection.get')throw new Error('当前选择无法确认，请继续查询原请求。');
        selection=current.result.selection;
      }
      const previous=state.selected,previousWorkspace=state.workspace;
      applySelection(selection);$('workspace').value=state.workspace||'';clearNavigation();
      if(created){
        if(mobileShell){$('create-prompt').value='';$('create-dialog').close();}
        try{await catalog(false,previous);}
        catch(_){show(conversationVisible()?'status':'navigation-status','会话已创建，列表更新失败，请刷新。',true);return true;}
        if(mobileShell&&state.selected===created.targetRef)$('current').focus({preventScroll:true});
        if(state.selected!==created.targetRef)show('navigation-status','会话已创建，可从会话列表打开。');
        return true;
      }
      if(error?.code==='PERMISSION_DENIED'||state.workspace&&!state.workspaces.some(w=>w.sessionWorkspaceRef===state.workspace))await catalog();
      else if(previousWorkspace!==state.workspace){state.sessions=[];state.nextCursor=null;await sessionPage(false,previous);}
      else await displaySelection(previous);
      navigationStatus(rejection||(mobileShell?'':'已同步当前选择'),!!rejection,creation);return true;
    }
    navigationStatus(creation?'新建结果未确认，请查询原请求。':'切换结果未确认，请查询原请求。',true);return false;
  }
  async function checkNavigation() {
    const pending=state.navigationPending;if(!pending||state.navigationChecking)return;
    state.navigationChecking=true;
    try{await finishNavigation(await request('requests/'+encodeURIComponent(pending.requestId)),true);}
    catch(error){if(pending.kind!=='create')throw error;navigationStatus('暂时无法查询新建结果。请稍后查询原请求。',true,true);}
    finally{state.navigationChecking=false;controls();}
  }
  async function changeSelection(type,payload,kind) {
    if(state.navigationPending)return;
    const pending={requestId:randomId(),viewId:state.viewId,entry:state.entry,...(kind?{kind}:{})};
    state.navigationPending=pending;sessionStorage.setItem('channel-navigation',JSON.stringify(pending));controls();
    navigationStatus(kind==='create'?'正在创建会话…':'正在确认切换…');
    try{await finishNavigation(await navigationRequest(type,{...payload,expectedBindingRevision:state.selectionRevision},pending.requestId));}
    catch(error){
      if(state.navigationPending)navigationStatus(kind==='create'?'新建结果未确认，继续查询原请求。':'切换结果未确认，继续查询原请求。',true);
      else if(kind==='create')navigationStatus(error.message,true,true);
      else show(conversationVisible()?'status':'navigation-status',error.message,true);
    }
    finally{controls();}
  }
  async function readOperation(path,body) {
    const generation=state.generation,requestId=randomId();
    let result=await navigationRequest(path,body,requestId);
    for(let attempt=0;result.status==='accepted'&&attempt<12;attempt++){
      await new Promise(resolve=>setTimeout(resolve,250));result=await request('requests/'+encodeURIComponent(requestId),null,generation);
    }
    return result;
  }
  async function observe(ref=state.selected) {
    if(!ref)return;
    const generation=state.generation;state.lastStatusCheck=Date.now();
    try{
      const result=await readOperation('sessions/get',{targetRef:ref});
      if(result.status!=='completed'||result.result?.type!=='session.get'||result.result.session.targetRef!==ref||!result.result.session.available)
        throw new Error(result.error?.message||'未取得会话状态，请稍后刷新。');
      const incoming=result.result.session;
      if(ref===state.selected&&incoming.workspace?.sessionWorkspaceRef!==state.workspace)throw new Error('会话所属工作空间已变化，请刷新目录。');
      if(ref===state.selected&&!session(ref))state.sessions.push(incoming);
      state.sessions=state.sessions.map(s=>s.targetRef!==ref?s:{...s,...incoming,
        execution:s.execution&&incoming.execution&&s.execution.revision>incoming.execution.revision?s.execution:incoming.execution});
      if(Array.isArray(result.result.interactions))recoverInteractions(ref,result.result.interactions);
      renderSessions();return result;
    }catch(error){
      if(generation===state.generation){state.sessions=state.sessions.map(s=>s.targetRef===ref?{...s,execution:null}:s);controls();}
      throw error;
    }
  }
  async function selectSession(ref) {
    if(!session(ref)?.available)return;
    const changed=state.selected!==ref;
    if(changed){
      if(state.selected)conversation(state.selected).draft=$('text').value;
      await changeSelection('sessions/select',{targetRef:ref});
    }
    if(state.selected!==ref)return;
    if(mobileShell){
      mobileShell.dataset.view='conversation';
      const view=conversation(ref);
      if(view.unread){
        view.unread=0;
        renderSessions();
        $('conversation').scrollTop=$('conversation').scrollHeight;
      }
      $('current').focus({preventScroll:true});
    }else if(changed)$('text').focus();
  }
  function terminalTaskLabel(message) {
    const scope=message.receipt?.taskScope;
    const label=scope==='main'?'主任务':scope==='child'?'子任务':'任务';
    if(message.type==='task.completed')return label+'已完成';
    if(message.type==='task.failed')return label+'失败';
    if(message.type==='task.cancelled')return label+'已取消';
    return null;
  }
  function receive(message) {
    if(!message.targetRef){notice('收到一条未标注会话的旧格式消息，请在 CoWork 中查看。');return;}
    if(!session(message.targetRef)){state.deliveries.push(message);return;}
    if(message.packet?.type?.startsWith('interaction.')){interactionEvent(message.packet);return;}
    const terminal=terminalTaskLabel(message);
    if(terminal&&message.deliveryId) {
      const caption=terminal;
      const terminalSources=message.receipt?.sources||message.packet?.payload?.completion?.sources;
      if(!state.completions.has(message.deliveryId))state.completions.set(message.deliveryId,{message,card:item(message.targetRef,caption,message.text,false,null,false,terminalSources)});
      refreshCompletions();renderSessions();return;
    }
    const caption=message.type==='message.ready'?'CoWork':message.type==='task.failed'?'执行失败':'会话动态';
    const body=message.type==='task.waiting'?'本轮已暂停，请查看会话状态继续。':message.text;
    const msgSources=message.sources||message.receipt?.sources||message.packet?.payload?.completion?.sources;
    if(!message.messageRef||!conversation(message.targetRef).cards.some(c=>c.messageRef===message.messageRef))
      item(message.targetRef,caption,body,false,message.messageRef,false,msgSources);
    refreshCompletions();renderSessions();
    if(message.targetRef===state.selected)state.lastStatusCheck=0;
  }

  function refreshCompletions() {
    for(const {message,card} of state.completions.values()) {
      const refs=message.packet?.payload?.resultMessageRefs||[];
      const available=new Set(conversation(message.targetRef).cards.map(c=>c.messageRef).filter(Boolean));
      card.body.textContent=refs.some(ref=>!available.has(ref))?'任务已完成，结果同步中…':(message.text||'任务已完成。');
    }
  }
  async function markRead(ids) {
    if(ids.length&&state.consumerRef)await request('inbox/ack',{consumerRef:state.consumerRef,kind:'read',deliveryIds:ids});
  }
  async function flushNoticeReads() {
    if(document.visibilityState!=='visible'||!state.consumerRef||!state.noticeReadPending.size)return;
    const ids=[...state.noticeReadPending].slice(0,50);
    try{await markRead(ids);for(const id of ids)state.noticeReadPending.delete(id);}catch(_){}
  }
  function renderNotifications() {
    const region=$('task-notifications');
    const signature=JSON.stringify([...state.notifications.keys()])+!!state.showAllNotices;
    if(region.dataset.signature===signature)return;region.dataset.signature=signature;region.replaceChildren();
    const notices=[...state.notifications.values()];
    if(notices.length>1){const count=document.createElement('p');count.textContent=`有 ${notices.length} 条任务提醒`;region.append(count);}
    if(notices.length>3&&!state.showAllNotices){const more=document.createElement('button');more.type='button';more.textContent='查看全部提醒';more.addEventListener('click',()=>{state.showAllNotices=true;renderNotifications();});region.append(more);}
    for(const message of state.showAllNotices?notices:notices.slice(-3)) {
      const box=document.createElement('article'),label=document.createElement('p'),open=document.createElement('button'),close=document.createElement('button');
      const r=message.receipt,src=message.presentation?.source;
      const statusText=terminalTaskLabel(message);
      box.className='task-notice';
      const header=[statusText,r?.workspaceLabel||src?.workspaceLabel,r?.sessionLabel||src?.sessionLabel||message.sourceLabel,r?.query||src?.taskSummary].filter(Boolean).join(' · ');
      label.textContent=r?.result?`${header}\n${r.result}`:header;
      open.type=close.type='button';open.textContent='查看原会话';close.textContent='关闭提醒';
      open.dataset.sourceNavigation='';open.disabled=$('workspace').disabled;
      open.addEventListener('click',()=>action(async()=>{
        const result=await readOperation('sessions/get',{targetRef:message.targetRef});
        const target=result.result?.session;
        if(result.status!=='completed'||!target?.available||target.targetRef!==message.targetRef)throw new Error('原会话已不可访问，请刷新授权。');
        const workspace=target.workspace?.sessionWorkspaceRef;
        if(!workspace)throw new Error('无法确认原工作空间，请刷新会话目录。');
        if(state.workspace!==workspace)await changeSelection('workspaces/select',{sessionWorkspaceRef:workspace});
        if(state.navigationPending||state.workspace!==workspace)return;
        if(!session(target.targetRef))state.sessions.push(target);
        await selectSession(target.targetRef);
        if(state.selected!==target.targetRef)return;
        state.notifications.delete(message.deliveryId);state.noticeReadPending.delete(message.deliveryId);renderNotifications();await markRead([message.deliveryId]);
        conversation(target.targetRef).readPending.delete(message.deliveryId);
        const completion=state.completions.get(message.deliveryId);completion?.card.box.scrollIntoView({block:'center'});
      }));
      close.addEventListener('click',()=>{state.notifications.delete(message.deliveryId);state.noticeReadPending.delete(message.deliveryId);renderNotifications();if(message.deliveryId)void markRead([message.deliveryId]).catch(()=>{});});
      const noticeSources=renderSources(r?.sources||message.packet?.payload?.completion?.sources);
      box.append(label);if(noticeSources)box.append(noticeSources);box.append(open,close);region.append(box);
    }
  }

  const contentText=parts=>(parts||[]).map(p=>p.type==='text'?p.text:'[此内容请在 CoWork 查看]').join('\n');
  function interactionStorage(card,value) {
    const key='channel-interaction:'+state.entry+':'+state.viewId+':'+card.ref;
    if(value===undefined){try{return JSON.parse(sessionStorage.getItem(key));}catch(_){return null;}}
    if(value===null)sessionStorage.removeItem(key);else sessionStorage.setItem(key,JSON.stringify(value));
  }
  function interactionControls(card) {
    const disabled=!state.online||card.closed||!!card.pending||state.busy;
    for(const field of card.form.querySelectorAll('input,textarea,button'))field.disabled=disabled;
    card.lookup.disabled=!state.online||state.busy;card.lookup.hidden=!card.pending;
  }
  function closeInteraction(card,label) {
    card.closed=true;card.feedback.textContent=card.applied?'回应已生效':label;interactionControls(card);
    // A terminal fact from another client does not prove our unknown write succeeded.
    if(card.pending)card.feedback.textContent+='；本次提交仍需查询原请求。';
  }
  function interactionEvent(packet) {
    const target=packet.context?.targetRef,p=packet.payload;
    if(!target||!p?.interactionRef||!Number.isSafeInteger(p.revision))return;
    const view=conversation(target),existing=view.interactions.get(p.interactionRef);
    if(existing&&existing.revision>p.revision)return;
    if(packet.type!=='interaction.required') {
      if(existing){existing.revision=p.revision;closeInteraction(existing,({'interaction.resolved':'事项已处理','interaction.cancelled':'事项已取消','interaction.expired':'事项已过期'})[packet.type]||'事项已结束');}
      return;
    }
    if(existing&&existing.revision===p.revision)return;
    if(existing)closeInteraction(existing,'事项版本已更新，请处理新表单。');
    const card=item(target,p.prompt.kind==='approval'?'CoWork · 请求批准':'CoWork · 需要回答',contentText(p.prompt.content),false,null,true);
    Object.assign(card,{ref:p.interactionRef,target,revision:p.revision,prompt:p.prompt,closed:false,pending:null});
    card.box.classList.add('interaction');card.box.dataset.interactionRef=card.ref;
    const form=document.createElement('form');card.form=form;form.className='interaction-form';
    if(p.prompt.kind==='approval') {
      const operation=document.createElement('p');operation.textContent='操作：'+(p.prompt.operation?.name||'请求批准');form.append(operation);
      if(p.prompt.operation?.arguments){const args=document.createElement('pre');args.textContent=JSON.stringify(p.prompt.operation.arguments,null,2);form.append(args);}
      for(const [kind,label] of [['approve','同意'],['reject','拒绝']])if(p.prompt.allowedResponses.includes(kind)) {
        const button=document.createElement('button');button.type='submit';button.name='decision';button.value=kind;button.textContent=label;form.append(button);
      }
    } else for(const question of p.prompt.questions) {
      const group=document.createElement('fieldset'),legend=document.createElement('legend');group.dataset.question=question.questionId;
      legend.textContent=contentText(question.content)+(question.required?'（必答）':'');group.append(legend);
      if(question.input.type==='choice') {
        for(const option of question.input.options) {
          const label=document.createElement('label'),input=document.createElement('input'),text=document.createElement('span');
          input.type=question.input.multiple?'checkbox':'radio';input.name=card.ref+':'+question.questionId;input.value=option.optionId;
          text.textContent=option.label+(option.recommended?'（推荐）':'')+(option.description?' · '+option.description:'');label.append(input,text);group.append(label);
        }
        if(question.input.allowOther) {
          const label=document.createElement('label'),input=document.createElement('input'),text=document.createElement('span');
          input.type=question.input.multiple?'checkbox':'radio';input.name=card.ref+':'+question.questionId;input.value='__other';text.textContent='其他';label.append(input,text);group.append(label);
          const other=document.createElement('input');other.type='text';other.dataset.other='true';other.setAttribute('aria-label',contentText(question.content)+' · 其他答案');group.append(other);
        }
      } else {const input=document.createElement('textarea');input.setAttribute('aria-label',contentText(question.content));group.append(input);}
      form.append(group);
    }
    if(p.prompt.kind==='questions'&&p.prompt.allowedResponses.includes('answer')){const button=document.createElement('button');button.type='submit';button.textContent='提交整组答案';form.append(button);}
    const feedback=document.createElement('p');feedback.className='interaction-feedback';feedback.setAttribute('role','status');card.feedback=feedback;
    const lookup=document.createElement('button');lookup.type='button';lookup.textContent='查询回应结果';card.lookup=lookup;lookup.hidden=true;
    lookup.addEventListener('click',()=>action(()=>lookupInteraction(card)));
    card.box.append(form,feedback,lookup);view.interactions.set(card.ref,card);
    const saved=interactionStorage(card);if(saved){card.pending=saved;feedback.textContent='此前回应结果待确认，请查询原请求。';}
    if(p.expiresAt&&Date.parse(p.expiresAt)<=Date.now())closeInteraction(card,'事项已过期');
    form.addEventListener('submit',event=>{event.preventDefault();if(card.pending||card.closed)return;
      try {
        const response=p.prompt.kind==='approval'?{kind:event.submitter?.value}:collectAnswers(card);
        if(!p.prompt.allowedResponses.includes(response.kind))throw new Error('请选择允许的回应。');
        action(()=>submitInteraction(card,response));
      }catch(error){feedback.textContent=error.message;feedback.classList.add('error');}
    });
    interactionControls(card);
  }
  function collectAnswers(card) {
    const answers=[];
    for(const q of card.prompt.questions) {
      const group=[...card.form.querySelectorAll('fieldset')].find(g=>g.dataset.question===q.questionId);
      if(q.input.type==='choice') {
        const checked=[...group.querySelectorAll('input:checked')].map(i=>i.value),other=checked.includes('__other')?group.querySelector('[data-other]').value.trim():null;
        if(!checked.length){if(!q.required)continue;throw new Error('请回答全部必答题。');}
        if(checked.includes('__other')&&!other)throw new Error('请填写其他答案。');
        answers.push({questionId:q.questionId,kind:'choice',optionIds:checked.filter(id=>id!=='__other'),...(other?{otherText:other}:{})});
      } else {
        const text=group.querySelector('textarea').value.trim();if(!text){if(!q.required)continue;throw new Error('请回答全部必答题。');}
        answers.push({questionId:q.questionId,kind:'text',content:[{partId:'answer',type:'text',text,format:'plain'}]});
      }
    }
    return {kind:'answer',answers};
  }
  function interactionOutcome(card,result) {
    if(result.status==='completed'&&result.result?.type==='interaction.respond'&&result.result.interactionRef===card.ref) {
      card.pending=null;card.applied=true;interactionStorage(card,null);closeInteraction(card,'回应已生效');return true;
    }
    if(result.status==='rejected') {
      card.pending=null;interactionStorage(card,null);
      card.feedback.textContent=result.error?.message||'回应未受理，请刷新待办。';card.feedback.classList.add('error');
      if(['INTERACTION_STALE','PERMISSION_DENIED','AUTH_REQUIRED'].includes(result.error?.code))card.closed=true;
      interactionControls(card);return true;
    }
    card.feedback.textContent='回应结果尚未确认，请查询原请求。';interactionControls(card);return false;
  }
  async function submitInteraction(card,response) {
    if(card.pending||card.closed)return;
    const pending={id:randomId(),revision:card.revision};card.pending=pending;
    interactionStorage(card,pending);card.feedback.classList.remove('error');card.feedback.textContent='正在提交回应…';interactionControls(card);
    try {
      const result=await navigationRequest('interactions/respond',{interactionRef:card.ref,expectedRevision:pending.revision,response},pending.id);
      interactionOutcome(card,result);
    }catch(error){card.feedback.textContent='回应结果尚未确认，请查询原请求。';}
    interactionControls(card);
    try{await observe(card.target);}catch(_){}
  }
  async function lookupInteraction(card) {
    if(!card.pending)return;
    try{interactionOutcome(card,await request('requests/'+encodeURIComponent(card.pending.id)));}
    catch(error){card.feedback.textContent='查询暂时失败，原请求已保留，请重试查询。';}
    interactionControls(card);
  }
  function recoverInteractions(target,packets) {
    const present=new Set();
    for(const packet of packets)if(packet.context?.targetRef===target){present.add(packet.payload.interactionRef);interactionEvent(packet);}
    for(const card of conversation(target).interactions.values())if(!present.has(card.ref)&&!card.closed)closeInteraction(card,'事项已结束或已在其他客户端处理');
  }

  async function catalog(append=false,previous=state.selected) {
    state.lastCatalogCheck=Date.now();
    if(!append)await navigationSnapshot();
    return sessionPage(append,previous);
  }
  async function sessionPage(append,previous) {
    const cursor=append?state.nextCursor:null;
    if(!state.workspace){state.sessions=[];state.nextCursor=null;state.catalogReady=true;renderConversation();return;}
    const result=await readOperation('sessions/query',{sessionWorkspaceRef:state.workspace,limit:20,...(cursor?{cursor}:{})});
    if(result.status!=='completed'||result.result?.type!=='session.list')throw new Error(result.error?.message||'会话列表加载失败，请刷新。');
    const page=result.result;
    if(append&&page.nextCursor&&page.nextCursor===cursor)throw new Error('会话分页没有前进，请刷新。');
    state.sessions=append?Array.from(new Map([...state.sessions,...page.items].map(s=>[s.targetRef,s])).values()):
      page.items.map(s=>({...s,execution:s.execution||session(s.targetRef)?.execution}));
    state.nextCursor=page.nextCursor||null;state.catalogReady=true;
    if(state.selected&&!session(state.selected)) {
      // A recovered selection can be on a later page. Verify it, never replace it with page one.
      const selected=await readOperation('sessions/get',{targetRef:state.selected});
      if(selected.status!=='completed'||selected.result?.session?.workspace?.sessionWorkspaceRef!==state.workspace)
        throw new Error('当前选择无法确认，请刷新工作空间。');
      state.sessions.push(selected.result.session);
    }
    await displaySelection(previous);
    return result;
  }
  async function displaySelection(previous) {
    // Other workspaces retain their own drafts and delayed replies.
    const queued=state.deliveries;state.deliveries=[];queued.forEach(receive);
    renderConversation();
    if(state.selected&&previous!==state.selected){await observe();if(!conversation(state.selected).historyLoaded)await loadHistory();}
  }
  function outcome(result,pending) {
    const {card,ref}=pending;
    if(result.status==='rejected'){
      card.meta.textContent='你 · 未发送';card.body.textContent=pending.text+'\n'+(result.error?.message||'请求未被受理');card.box.classList.add('error');
      if(state.selected===ref)show('status',result.error?.message||'请求未被受理',true);
      return true;
    }
    if(result.status==='accepted'||result.status==='completed'){
      card.meta.textContent=result.status==='completed'?'你 · 已发送':'你 · 已受理';
      const settled=result.status==='completed'||result.acceptedBy==='agent'||!!result.taskRef;
      if(settled&&conversation(ref).draft===pending.text)conversation(ref).draft='';
      if(state.selected===ref){if(settled&&$('text').value===pending.text)$('text').value='';show('status',settled?'消息已受理，正在等待回复。':'消息已接收，正在确认发送结果。');}
      return settled;
    }
    card.meta.textContent='你 · 发送结果待确认';
    if(state.selected===ref)show('status','发送结果未确认，请查询原请求，避免重复发送。',true);
    return false;
  }
  async function lookup(pending) {
    const result=await request('requests/'+encodeURIComponent(pending.id));
    if(outcome(result,pending)){
      try{await observe(pending.ref);}catch(_){/* An unavailable observation keeps sending disabled. */}
      if(state.pending===pending)state.pending=null;pending.button?.remove();
    }
    controls();
  }
  function resumeOutcome(result,pending) {
    if(result.status==='accepted'||result.status==='completed'){
      if(state.resumePending===pending)state.resumePending=null;
      show('status','已提交恢复，正在同步会话状态…');return true;
    }
    if(result.status==='rejected'){
      if(state.resumePending===pending)state.resumePending=null;
      show('status',result.error?.message||'当前会话无法恢复，请刷新状态。',true);return true;
    }
    show('status','恢复结果尚未确认，请点击「核对恢复结果」，避免重复提交。',true);return false;
  }
  async function lookupResume(pending) {
    const result=await request('requests/'+encodeURIComponent(pending.id));
    if(resumeOutcome(result,pending)){
      try{await observe(pending.ref);}catch(_){/* Keep current status visible until next sync. */}
    }
    controls();
  }
  async function resumeSession() {
    if(!state.online||!state.selected)return;
    if(state.resumePending&&state.resumePending.ref===state.selected){await lookupResume(state.resumePending);return;}
    const generation=state.generation,ref=state.selected;
    const pending={id:randomId(),ref};
    show('status','正在恢复会话…');
    try{
      const result=await navigationRequest('sessions/resume',{targetRef:ref},pending.id);
      if(!resumeOutcome(result,pending))state.resumePending=pending;
      try{await observe(ref);}catch(_){/* Keep status until next sync. */}
    }catch(error){
      if(generation!==state.generation)return;
      state.resumePending=pending;
      show('status','恢复结果未确认，请点击「核对恢复结果」，避免重复提交。',true);
    }
  }
  function queryButton(pending) {
    if(pending.button)return;
    const button=document.createElement('button');button.type='button';button.textContent='查询发送结果';
    button.addEventListener('click',()=>action(()=>lookup(pending)));pending.card.box.append(button);pending.button=button;
  }
  async function poll(generation) {
    if(generation!==state.generation)return;
    try{
      if(state.gap)return;
      const result=await request(`inbox?consumerKey=${encodeURIComponent(state.viewId)}${state.inboxCursor?'&cursor='+encodeURIComponent(state.inboxCursor):''}`,null,generation);
      if(result.status==='gap') {
        state.gap=result.resyncCursor;$('inbox-gap').hidden=false;$('inbox-resync').disabled=false;
        state.online=true;state.failures=0;connection('已连接，部分收件需要重新同步。');controls();return;
      }
      if(result.consumerRef)state.consumerRef=result.consumerRef;
      // This view has no durable local message cache: it never sends a received acknowledgement.
      // Reload replays the server inbox, while read acknowledgements only record actual viewing.
      if(state.stream&&state.stream!==result.streamId)notice('连接已恢复。服务已重启，刷新页面可以重新加载聊天记录。');
      state.stream=result.streamId||'';state.after=result.next??state.after;
      let refreshMobileCatalog=false;
      for(const message of result.messages||[]){const key=message.deliveryId||state.stream+':'+message.sequence;
        if(message.sequence!=null&&state.seen.has(key))continue;
        if(message.sequence!=null)state.seen.add(key);
        receive(message);
        if(mobileShell&&!conversationVisible()&&session(message.targetRef))refreshMobileCatalog=true;
        if(mobileShell&&state.consumerRef&&message.deliveryId&&!message.readAt&&session(message.targetRef))
          conversation(message.targetRef).readPending.add(message.deliveryId);
        const nKind=message.presentation?.notification?.kind;
        if(message.deliveryId&&terminalTaskLabel(message)&&nKind===message.type.replace('.','_')&&!message.readAt&&
          (message.targetRef!==state.selected||!conversationVisible())){
          state.notifications.set(message.deliveryId,message);
          if(message.deliveryId)state.noticeReadPending.add(message.deliveryId);
        }
      }
      if(refreshMobileCatalog)renderSessions();
      renderNotifications();
      await flushNoticeReads();
      if(document.visibilityState==='visible'&&conversationVisible()){
        const pending=mobileShell&&state.selected?conversation(state.selected).readPending:null;
        const readIds=mobileShell?[...(pending||[])].slice(0,50):
          (result.messages||[]).filter(m=>m.deliveryId&&m.targetRef===state.selected).map(m=>m.deliveryId);
        if(readIds.length){await markRead(readIds);for(const id of readIds)pending?.delete(id);}
      }
      state.inboxCursor=result.nextCursor||state.inboxCursor;
      state.online=true;state.failures=0;connection('已连接');controls();
      if(state.navigationPending&&!state.busy)try{await checkNavigation();}catch(_){/* Never resubmit a switch. */}
      if(state.pending)try{await lookup(state.pending);}catch(_){/* Keep the original request available for lookup. */}
      if(state.resumePending&&!state.busy)try{await lookupResume(state.resumePending);}catch(_){/* Keep original resume request for lookup. */}
      if(!state.busy)for(const view of state.conversations.values())for(const card of view.interactions.values())
        if(card.pending)await lookupInteraction(card);
      if(state.selected&&!state.busy&&!state.pending&&Date.now()-state.lastStatusCheck>=10000)
        try{await observe();}catch(error){show('status',error.message,true);}
      if(state.catalogReady&&!state.nextCursor&&!state.busy&&!state.pending&&!state.navigationPending&&Date.now()-state.lastCatalogCheck>=30000)
        try{await catalog();}catch(error){notice(error.message);}
    }catch(error){
      if(generation!==state.generation)return;
      state.online=false;state.failures++;
      const fallback=state.connecting?'连接失败，请检查网络和接入口后重试。':'连接中断，消息和草稿已保留。正在恢复…';
      connection(error.status===401?error.message:fallback,true);controls();
      if(error.status===401){clearSavedAuth();if(!mobileShell)$('connection-dialog').showModal();}
      if(state.connecting||error.status===401||state.failures>=5)return;
    }
    if(generation===state.generation)state.timer=setTimeout(()=>poll(generation),Math.min(30000,2000*2**state.failures));
  }
  async function action(work) {
    if(state.busy)return;state.busy=true;controls();
    if(mobileShell)$('catalog-error').hidden=true;
    try{await work();}catch(error){
      if(mobileShell&&!conversationVisible()){
        show('catalog-error',error.message,true);$('catalog-error').hidden=false;
      }else show('status',error.message,true);
    }finally{state.busy=false;controls();}
  }
  $('connection-settings').addEventListener('click',()=>$('connection-dialog').showModal());
  if(mobileShell){
    $('open-connection').addEventListener('click',()=>$('connection-dialog').showModal());
    $('close-create').disabled=false;
    $('close-create').addEventListener('click',()=>$('create-dialog').close());
    $('new-session').addEventListener('click',()=>{
      const workspaces=creatableWorkspaces();
      const field=$('create-workspace'),previous=field.value;
      field.replaceChildren(new Option('选择工作空间',''),...workspaces.map(w=>new Option(w.label,w.sessionWorkspaceRef)));
      const allowed=ref=>workspaces.some(w=>w.sessionWorkspaceRef===ref);
      field.value=allowed(previous)?previous:allowed(state.workspace)?state.workspace:workspaces.length===1?workspaces[0].sessionWorkspaceRef:'';
      $('create-session-form').hidden=!workspaces.length;
      $('create-unavailable').hidden=!!workspaces.length;
      show('create-feedback','');
      $('create-dialog').showModal();
    });
    $('create-session-form').addEventListener('submit',event=>{
      event.preventDefault();
      if($('create-submit').disabled)return;
      const workspace=$('create-workspace'),prompt=$('create-prompt');
      workspace.removeAttribute('aria-invalid');prompt.removeAttribute('aria-invalid');
      const invalid=!creatableWorkspaces().some(w=>w.sessionWorkspaceRef===workspace.value)?workspace:
        !prompt.value.trim()||new TextEncoder().encode(prompt.value).length>65536?prompt:null;
      if(invalid){
        invalid.setAttribute('aria-invalid','true');invalid.focus();
        show('create-feedback',invalid===workspace?'请选择允许新建会话的工作空间。':prompt.value.trim()?'第一条消息过长，请缩短后再发送。':'请输入第一条消息。',true);
        return;
      }
      action(()=>changeSelection('sessions/create',{sessionWorkspaceRef:workspace.value,userPrompt:prompt.value},'create'));
    });
    $('create-check').addEventListener('click',()=>action(checkNavigation));
    $('back-to-sessions').disabled=false;
    $('back-to-sessions').addEventListener('click',()=>{
      mobileShell.dataset.view='catalog';
      const active=$('session-list').querySelector('[aria-current="true"]:enabled');
      (active||$('catalog-title')).focus();
    });
  }
  $('close-settings').addEventListener('click',()=>$('connection-dialog').close());
  $('toggle').addEventListener('click',()=>{const visible=$('token').type==='password';$('token').type=visible?'text':'password';$('toggle').textContent=visible?'隐藏':'显示';$('toggle').setAttribute('aria-label',visible?'隐藏页面令牌':'显示页面令牌');$('toggle').setAttribute('aria-pressed',String(visible));});
  const entryKind = new URLSearchParams(location.search).get('entryKind') === 'console' ? 'console' : 'chat';
  const authStorageKey = 'channel-web-auth:' + entryKind;
  function loadSavedAuth() {
    try {
      const raw = localStorage.getItem(authStorageKey);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      return (parsed && typeof parsed.entry === 'string' && parsed.entry && typeof parsed.token === 'string' && parsed.token) ? parsed : null;
    } catch (_) { return null; }
  }
  function saveAuth(entry, token) {
    try { localStorage.setItem(authStorageKey, JSON.stringify({ entry, token })); } catch (_) {}
  }
  function clearSavedAuth() {
    try { localStorage.removeItem(authStorageKey); } catch (_) {}
  }
  async function connectWith(entry, token) {
    if(state.connecting||state.busy||state.pending)return;
    $('entry').value=entry;$('token').value=token;
    if(!entry||!token){const field=!entry?$('entry'):$('token');field.setAttribute('aria-invalid','true');field.focus();connection('请填写接入口和页面令牌。',true);return;}
    $('entry').removeAttribute('aria-invalid');$('token').removeAttribute('aria-invalid');
    if(state.selected)conversation(state.selected).draft=$('text').value;
    const changed=entry!==state.entry||token!==state.token;
    clearTimeout(state.timer);state.generation++;const generation=state.generation;
    if(changed){state.conversations.clear();state.seen.clear();state.deliveries=[];state.notifications.clear();state.noticeReadPending.clear();state.completions.clear();renderNotifications();if(mobileShell)$('create-prompt').value='';}state.inboxCursor=null;state.consumerRef=null;state.gap=null;$('inbox-gap').hidden=true;
    Object.assign(state,{entry,token,online:false,connecting:true,selected:null,workspace:null,workspaces:[],selectionRevision:0,sessions:[],nextCursor:null,catalogReady:false,stream:'',after:0,failures:0,resumePending:null});
    notice('');renderConversation();connection('正在连接…');
    try{
      await poll(generation);
      if(generation===state.generation&&state.online){
        saveAuth(entry,token);
        if($('connection-dialog')?.open)$('connection-dialog').close();
        await action(()=>catalog());
        if(mobileShell)$(state.selected?'current':'catalog-title').focus({preventScroll:true});
      }
    }finally{if(generation===state.generation){state.connecting=false;controls();}}
  }
  $('settings').addEventListener('submit',async event=>{
    event.preventDefault();
    await connectWith($('entry').value.trim(),$('token').value);
  });
  document.addEventListener('visibilitychange',()=>{void flushNoticeReads();});
  new ResizeObserver(entries=>document.documentElement.style.setProperty('--composer-height',entries[0].contentRect.height+'px')).observe(document.querySelector('.composer-wrap'));
  $('inbox-resync').addEventListener('click',()=>{if(!state.gap)return;state.inboxCursor=state.gap;state.gap=null;$('inbox-gap').hidden=true;$('inbox-resync').disabled=true;clearTimeout(state.timer);poll(state.generation);});
  $('workspace').addEventListener('change',()=>{const ref=$('workspace').value;$('workspace').value=state.workspace||'';if(ref)action(()=>changeSelection('workspaces/select',{sessionWorkspaceRef:ref}));});
  $('navigation-check').addEventListener('click',()=>action(checkNavigation));
  $('refresh').addEventListener('click',()=>action(async()=>{await catalog();if(state.selected)await observe();}));
  $('more-sessions').addEventListener('click',()=>action(()=>catalog(true)));
  $('search').addEventListener('input',renderSessions);
  $('check').addEventListener('click',()=>action(()=>observe()));
  $('resume')?.addEventListener('click',()=>action(resumeSession));
  $('history-more').addEventListener('click',()=>loadHistory(state.selected,true));
  $('history-retry').addEventListener('click',()=>loadHistory(state.selected,!!conversation(state.selected)?.historyCursor));
  $('text').addEventListener('input',()=>{if(state.selected)conversation(state.selected).draft=$('text').value;controls();});
  $('text').addEventListener('keydown',event=>{if(!mobileShell&&event.key==='Enter'&&!event.shiftKey&&!event.isComposing){event.preventDefault();$('compose').requestSubmit();}});
  $('compose').addEventListener('submit',event=>{
    event.preventDefault();if(!state.online||state.busy||state.pending||state.navigationPending||state.navigationChecking||!state.selected)return;
    const text=$('text').value,hint=executionHint();
    if(!text.trim()){$('text').setAttribute('aria-invalid','true');$('text').focus();show('status','请输入消息。',true);return;}
    if(hint){show('status',hint,true);return;}
    $('text').removeAttribute('aria-invalid');
    action(async()=>{
      const generation=state.generation,ref=state.selected;
      const pending={id:randomId(),ref,text,card:item(ref,'你 · 发送中',text,true)};
      show('status','正在发送…');
      try{
        const result=await navigationRequest('chat/messages',{targetRef:ref,expectedBindingRevision:state.selectionRevision,text},pending.id);
        if(!outcome(result,pending)){state.pending=pending;queryButton(pending);}
        try{await observe(ref);}catch(_){/* Keep the original receipt and draft visible. */}
      }catch(error){
        if(generation!==state.generation)return;
        pending.card.meta.textContent='你 · 发送结果待确认';state.pending=pending;queryButton(pending);
        show('status','发送结果未确认，草稿已保留。请查询原请求，避免重复发送。',true);
      }
    });
  });
  $('close-settings').disabled=false;$('toggle').disabled=false;
  renderSessions();
  const connectMatch = /^#channel-connect=([A-Za-z0-9_-]{43})$/.exec(location.hash || '');
  if (connectMatch) {
    const ticket = connectMatch[1];
    history.replaceState(null, '', location.pathname + location.search);
    connection('正在验证 CoWork 入口票据…');
    fetch(`/web/managed-entries/${encodeURIComponent(entryKind)}/redeem`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ticket }),
    }).then(async r => {
      const data = await r.json();
      if (!r.ok || !data.entryRef || !data.token) throw new Error(data.error?.message || '入口票据无效或已过期，请从 CoWork 重新打开。');
      saveAuth(data.entryRef, data.token);
      await connectWith(data.entryRef, data.token);
    }).catch(err => {
      connection(err.message || '入口票据无效或已过期，请从 CoWork 重新打开。', true);
      if (!mobileShell) $('connection-dialog').showModal();
    });
  } else {
    const saved = loadSavedAuth();
    if (saved) {
      void connectWith(saved.entry, saved.token);
    } else if (!mobileShell) {
      $('connection-dialog').showModal();
    }
  }
})();
