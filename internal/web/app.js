async function api(path, options) {
  const response = await fetch(path, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || response.statusText);
  return data;
}

document.addEventListener('alpine:init', () => {
  Alpine.data('dispatch', () => {
    let timer, refreshing = false, pending = false;
    let reconnect = 500;

    return {
      labels: { queued: 'Queued', running: 'Running', succeeded: 'Succeeded', dead: 'Dead letter', cancelled: 'Canceled' },
      priorities: { high: 'High', normal: 'Normal', low: 'Low' },
      inputs: {
        echo: ['Text', 'Text to echo'], delay: ['Duration', 'For example, 5s or 2m'],
        http: ['URL', 'https://example.org/']
      },
      form: { kind: 'echo', input: '', priority: 'normal', max_attempts: 3 },
      jobs: [], stats: {}, filter: '', pages: [0], selected: null,
      connection: 'Connecting…', loaded: false, saving: false, acting: false,
      error: '', notice: '', createError: '', detailError: '',

      get before() { return this.pages.at(-1); },
      init() {
        this.connect();
        this.refresh();
      },
      connect() {
        const url = new URL('/ws', location.href);
        url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
        const socket = new WebSocket(url);
        socket.onopen = () => { reconnect = 500; this.connection = 'Connected'; };
        socket.onmessage = () => this.schedule();
        socket.onclose = () => {
          this.connection = 'Reconnecting…';
          setTimeout(() => this.connect(), reconnect);
          reconnect = Math.min(8000, reconnect * 2);
        };
      },
      schedule() {
        if (timer) return;
        timer = setTimeout(() => { timer = null; this.refresh(); }, 60);
      },
      async refresh() {
        if (refreshing) { pending = true; return; }
        refreshing = true;
        const { filter, before } = this;
        const id = this.selected?.id;
        const query = new URLSearchParams({ status: filter });
        if (before) query.set('before', before);
        try {
          const [jobs, stats, detail] = await Promise.all([
            api('/api/jobs?' + query), api('/api/stats'), id && api('/api/jobs/' + id)
          ]);
          if (this.filter === filter && this.before === before) this.jobs = jobs;
          if (detail && this.selected?.id === id) this.selected = detail;
          this.stats = stats;
          this.loaded = true;
          this.error = '';
        } catch (error) {
          this.error = 'Could not refresh the queue. ' + error.message;
        } finally {
          refreshing = false;
          if (pending) { pending = false; this.schedule(); }
        }
      },
      firstPage() {
        this.pages = [0];
        this.schedule();
      },
      open(job) {
        this.selected = job;
        this.detailError = '';
        this.$refs.dialog.showModal();
        this.schedule();
      },
      async create() {
        this.saving = true;
        this.notice = this.createError = '';
        try {
          const job = await api('/api/jobs', {
            method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(this.form)
          });
          this.notice = 'Created job #' + job.id;
          this.filter = '';
          this.firstPage();
        } catch (error) {
          this.createError = error.message;
        } finally { this.saving = false; }
      },
      async action(name) {
        const id = this.selected.id;
        this.acting = true;
        this.detailError = '';
        try {
          const job = await api('/api/jobs/' + id + '/' + name, { method: 'POST' });
          if (this.selected?.id === id) this.selected = job;
        } catch (error) {
          if (this.selected?.id === id) this.detailError = error.message;
        } finally {
          this.acting = false;
          this.schedule();
        }
      }
    };
  });
});
