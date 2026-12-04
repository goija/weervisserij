// meekrap-album.js — Zelfstandige Web Component + WebRTC DataChannel + Solid POD
class MeekrapAlbum extends HTMLElement {
  constructor() {
    super();
    this.attachShadow({ mode: 'open' });
    this.db = null;
    this.photos = [];
    this.pendingDataUrl = null;

    // WebRTC state
    this.pc = null;
    this.dc = null;
    this.rxBuffers = new Map();
  }

  connectedCallback() {
    this.renderShell();
    this.initDB().then(() => this.refreshGallery());
  }

  // --- IndexedDB ---
  initDB() {
    return new Promise((resolve, reject) => {
      const req = indexedDB.open('WeervisserijMeekrapP2P', 1);
      req.onupgradeneeded = (e) => {
        const db = e.target.result;
        if (!db.objectStoreNames.contains('photos')) {
          db.createObjectStore('photos', { keyPath: 'id' });
        }
      };
      req.onsuccess = (e) => { this.db = e.target.result; resolve(); };
      req.onerror = (e) => reject(e.target.error);
    });
  }

  getAllPhotos() {
    return new Promise((resolve, reject) => {
      const tx = this.db.transaction('photos', 'readonly');
      const req = tx.objectStore('photos').getAll();
      req.onsuccess = () => resolve(req.result.sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0)));
      req.onerror = () => reject(req.error);
    });
  }

  putPhoto(photo) {
    return new Promise((resolve, reject) => {
      const tx = this.db.transaction('photos', 'readwrite');
      tx.objectStore('photos').put(photo);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  }

  deletePhoto(id) {
    return new Promise((resolve, reject) => {
      const tx = this.db.transaction('photos', 'readwrite');
      tx.objectStore('photos').delete(id);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  }

  async sha256(str) {
    const buf = new TextEncoder().encode(str);
    const hash = await crypto.subtle.digest('SHA-256', buf);
    return Array.from(new Uint8Array(hash)).map(b => b.toString(16).padStart(2, '0')).join('');
  }

  // --- WebRTC DataChannel (Serverloze SDP-uitwisseling) ---
  createPeerConnection() {
    // Lege iceServers voor puur lokaal netwerk, of voeg eigen STUN toe voor WAN
    const stun = this.getAttribute('stun') || '';
    const config = stun ? { iceServers: [{ urls: stun }] } : { iceServers: [] };
    this.pc = new RTCPeerConnection(config);

    this.pc.oniceconnectionstatechange = () => {
      this.setP2PStatus(`ICE-status: ${this.pc.iceConnectionState}`);
    };
  }

  waitForIceGatheringComplete(pc) {
    return new Promise((resolve) => {
      if (pc.iceGatheringState === 'complete') return resolve();
      const check = () => {
        if (pc.iceGatheringState === 'complete') {
          pc.removeEventListener('icegatheringstatechange', check);
          resolve();
        }
      };
      pc.addEventListener('icegatheringstatechange', check);
      setTimeout(resolve, 2500); // fallback timeout
    });
  }

  setupDataChannel(channel) {
    this.dc = channel;
    this.dc.onopen = () => {
      this.setP2PStatus('DataChannel OPEN — Klaar voor P2P-synchronisatie.');
      this.$('#btnP2PSync').disabled = false;
    };
    this.dc.onclose = () => {
      this.setP2PStatus('DataChannel gesloten.');
      this.$('#btnP2PSync').disabled = true;
    };
    this.dc.onmessage = (e) => this.handleIncomingMessage(e.data);
  }

  async startOffer() {
    this.createPeerConnection();
    const channel = this.pc.createDataChannel('meekrap-album', { ordered: true });
    this.setupDataChannel(channel);

    const offer = await this.pc.createOffer();
    await this.pc.setLocalDescription(offer);
    await this.waitForIceGatheringComplete(this.pc);

    this.$('#sdpLocal').value = JSON.stringify(this.pc.localDescription);
    this.setP2PStatus('Offer aangemaakt. Kopieer naar de andere browser en plak daar het Answer terug.');
  }

  async acceptOfferAndCreateAnswer() {
    const raw = this.$('#sdpRemote').value.trim();
    if (!raw) return this.setP2PStatus('Plak eerst een ontvangen Offer.', true);

    this.createPeerConnection();
    this.pc.ondatachannel = (e) => this.setupDataChannel(e.channel);

    await this.pc.setRemoteDescription(new RTCSessionDescription(JSON.parse(raw)));
    const answer = await this.pc.createAnswer();
    await this.pc.setLocalDescription(answer);
    await this.waitForIceGatheringComplete(this.pc);

    this.$('#sdpLocal').value = JSON.stringify(this.pc.localDescription);
    this.setP2PStatus('Answer aangemaakt. Stuur dit terug naar de initiator.');
  }

  async acceptAnswer() {
    const raw = this.$('#sdpRemote').value.trim();
    if (!raw || !this.pc) return this.setP2PStatus('Maak eerst een Offer en plak het ontvangen Answer.', true);
    await this.pc.setRemoteDescription(new RTCSessionDescription(JSON.parse(raw)));
    this.setP2PStatus('Answer verwerkt. Verbinding wordt opgebouwd...');
  }

  // --- Chunked P2P Overdracht (16 KB per chunk) ---
  async syncAllOverDataChannel() {
    if (!this.dc || this.dc.readyState !== 'open') {
      return this.setP2PStatus('Geen open DataChannel.', true);
    }
    const CHUNK_SIZE = 16000;
    for (const photo of this.photos) {
      const payload = JSON.stringify(photo);
      const total = Math.ceil(payload.length / CHUNK_SIZE);
      for (let i = 0; i < total; i++) {
        // Backpressure bewaking
        while (this.dc.bufferedAmount > 1024 * 512) {
          await new Promise(r => setTimeout(r, 30));
        }
        this.dc.send(JSON.stringify({
          type: 'photo-chunk',
          id: photo.id,
          index: i,
          total,
          data: payload.slice(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE)
        }));
      }
    }
    this.setP2PStatus(`${this.photos.length} foto('s) verzonden via WebRTC DataChannel.`);
  }

  async handleIncomingMessage(raw) {
    try {
      const msg = JSON.parse(raw);
      if (msg.type !== 'photo-chunk') return;

      if (!this.rxBuffers.has(msg.id)) {
        this.rxBuffers.set(msg.id, new Array(msg.total));
      }
      const chunks = this.rxBuffers.get(msg.id);
      chunks[msg.index] = msg.data;

      if (chunks.filter(Boolean).length === msg.total) {
        const photo = JSON.parse(chunks.join(''));
        this.rxBuffers.delete(msg.id);

        // SHA-256 integriteitscontrole
        const calcHash = await this.sha256(photo.dataUrl);
        if (photo.sha256 && calcHash !== photo.sha256) {
          return this.setP2PStatus(`Hash-mismatch voor ${photo.title}, geweigerd.`, true);
        }
        await this.putPhoto(photo);
        await this.refreshGallery();
        this.setP2PStatus(`Ontvangen & geverifieerd via P2P: ${photo.title}`);
      }
    } catch (err) {
      this.setP2PStatus('Fout in P2P-bericht: ' + err.message, true);
    }
  }

  // --- Solid POD (.ttl / .acl) ---
  buildTurtle() {
    const esc = v => (v || '').replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
    const lines = [
      '@prefix schema: <https://schema.org/> .',
      '@prefix dcterms: <http://purl.org/dc/terms/> .',
      '@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .',
      '@prefix ex: <https://weervisserij.vercel.app/vocab#> .',
      ''
    ];
    for (const p of this.photos) {
      lines.push(`<#${p.id}> a schema:ImageObject ;`);
      lines.push(`  dcterms:title "${esc(p.title)}" ;`);
      lines.push(`  dcterms:created "${esc(p.date)}"^^xsd:date ;`);
      lines.push(`  schema:contentLocation "${esc(p.location)}" ;`);
      lines.push(`  dcterms:description "${esc(p.description)}" ;`);
      lines.push(`  ex:sha256 "${esc(p.sha256)}" .`, '');
    }
    return lines.join('\n');
  }

  downloadFile(name, content, mime) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([content], { type: mime }));
    a.download = name;
    a.click();
  }

  async syncSolidPod() {
    const base = this.$('#podUrl').value.trim().replace(/\/?$/, '/');
    if (!base) return this.setP2PStatus('Vul eerst een Solid POD URL in.', true);
    try {
      const r1 = await fetch(base + 'index.ttl', {
        method: 'PUT',
        headers: { 'Content-Type': 'text/turtle' },
        body: this.buildTurtle()
      });
      if (!r1.ok) throw new Error(`HTTP ${r1.status}`);
      this.setP2PStatus(`Solid POD bijgewerkt: ${base}index.ttl`);
    } catch (e) {
      this.setP2PStatus('Solid POD fout: ' + e.message, true);
    }
  }

  // --- UI & Render ---
  $(sel) { return this.shadowRoot.querySelector(sel); }

  setP2PStatus(msg, err = false) {
    const el = this.$('#p2pStatus');
    el.textContent = msg;
    el.style.color = err ? '#8B0000' : '#A31C1C';
  }

  async refreshGallery() {
    this.photos = await this.getAllPhotos();
    const grid = this.$('#gallery');
    if (!this.photos.length) {
      grid.innerHTML = `<p style="color:#555;">Nog geen foto's in het lokale archief.</p>`;
      return;
    }
    grid.innerHTML = this.photos.map(p => `
      <article class="card">
        <img src="${p.dataUrl}" alt="${p.title}" />
        <div class="card-body">
          <h3>${p.title}</h3>
          <small>${p.date} &bull; ${p.location}</small>
          <p>${p.description || ''}</p>
          <button data-del="${p.id}">Verwijder</button>
        </div>
      </article>
    `).join('');

    grid.querySelectorAll('[data-del]').forEach(btn => {
      btn.onclick = async () => {
        await this.deletePhoto(btn.dataset.del);
        await this.refreshGallery();
      };
    });
  }

  renderShell() {
    const logoSrc = this.getAttribute('logo') || '';
    this.shadowRoot.innerHTML = `
      <style>
        :host {
          --meekrap: #A31C1C;
          --meekrap-soft: #FDF2F2;
          --border: #E2D5D5;
          --fs: 16px;
          display: block;
          font-family: system-ui, -apple-system, sans-serif;
          font-size: var(--fs);
          color: #1A1A1A;
          background: #FFFFFF;
          border: 2px solid var(--meekrap);
          border-radius: 6px;
          padding: 1.25rem;
        }
        :host(.lg) { --fs: 19px; }
        :host(.xl) { --fs: 22px; }
        header {
          display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
          gap: 1rem; border-bottom: 2px solid var(--meekrap); padding-bottom: 0.75rem; margin-bottom: 1rem;
        }
        .brand { display: flex; align-items: center; gap: 0.75rem; }
        .brand img { width: 48px; height: 48px; border-radius: 50%; border: 2px solid var(--meekrap); object-fit: cover; }
        h2, h3 { color: var(--meekrap); margin: 0 0 0.4rem 0; }
        button {
          font: inherit; font-size: 0.85em; font-weight: 600; padding: 0.4rem 0.75rem;
          border: 1.5px solid var(--meekrap); border-radius: 5px; background: #FFF; color: var(--meekrap); cursor: pointer;
        }
        button.primary { background: var(--meekrap); color: #FFF; }
        button:disabled { opacity: 0.45; cursor: not-allowed; }
        .panel {
          background: #F9F7F7; border: 1px solid var(--border); border-left: 4px solid var(--meekrap);
          padding: 1rem; border-radius: 5px; margin-bottom: 1rem;
        }
        .row { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 0.75rem; margin-bottom: 0.75rem; }
        input, textarea {
          width: 100%; box-sizing: border-box; padding: 0.45rem; font: inherit;
          border: 1px solid var(--border); border-radius: 4px;
        }
        .gallery { display: grid; grid-template-columns: repeat(auto-fill, minmax(240px, 1fr)); gap: 1rem; }
        .card { border: 1px solid var(--border); border-radius: 5px; overflow: hidden; background: #FFF; }
        .card img { width: 100%; aspect-ratio: 4/3; object-fit: cover; display: block; }
        .card-body { padding: 0.75rem; }
        .card-body p { margin: 0.35rem 0 0.6rem 0; font-size: 0.9em; }
        #p2pStatus { font-weight: 600; font-size: 0.85em; margin-top: 0.5rem; }
      </style>

      <header>
        <div class="brand">
          ${logoSrc ? `<img src="${logoSrc}" alt="Meekrap" />` : ''}
          <div>
            <h2>Weervisserij Meekrap Fotoalbum</h2>
            <small>Web Component &bull; WebRTC DataChannel &bull; Solid POD</small>
          </div>
        </div>
        <div style="display:flex; gap:0.4rem; flex-wrap:wrap;">
          <button id="fsNorm">A</button>
          <button id="fsLg">A+</button>
          <button id="fsXl">A++</button>
        </div>
      </header>

      <section class="panel">
        <h3>Foto toevoegen</h3>
        <div class="row">
          <input type="file" id="fileIn" accept="image/*" />
          <input type="text" id="titleIn" placeholder="Titel *" />
          <input type="text" id="locIn" placeholder="Locatie (bijv. Oosterschelde)" />
          <input type="date" id="dateIn" />
        </div>
        <textarea id="descIn" rows="2" placeholder="Beschrijving..."></textarea>
        <div style="margin-top:0.6rem;">
          <button class="primary" id="btnSave">Opslaan in lokaal archief</button>
        </div>
      </section>

      <section class="panel">
        <h3>WebRTC DataChannel (P2P Sync) &amp; Solid POD</h3>
        <div class="row">
          <div>
            <small><strong>Lokaal SDP (Offer / Answer om te delen):</strong></small>
            <textarea id="sdpLocal" rows="3" readonly placeholder="Klik op 'Maak Offer' of 'Verwerk Offer'"></textarea>
          </div>
          <div>
            <small><strong>Ontvangen SDP van peer:</strong></small>
            <textarea id="sdpRemote" rows="3" placeholder="Plak hier het ontvangen Offer of Answer"></textarea>
          </div>
        </div>
        <div style="display:flex; gap:0.5rem; flex-wrap:wrap; margin-bottom:0.75rem;">
          <button id="btnOffer">1. Maak Offer</button>
          <button id="btnAnswer">2. Verwerk Offer &rarr; Maak Answer</button>
          <button id="btnAcceptAns">3. Accepteer Answer</button>
          <button class="primary" id="btnP2PSync" disabled>Sync Album via DataChannel</button>
        </div>
        <div class="row" style="margin-bottom:0;">
          <input type="url" id="podUrl" placeholder="Solid POD URL (https://.../public/weervisserij/)" />
          <div style="display:flex; gap:0.4rem; flex-wrap:wrap;">
            <button id="btnSolidSync">PUT naar Solid POD</button>
            <button id="btnExportTtl">Download .ttl</button>
          </div>
        </div>
        <div id="p2pStatus"></div>
      </section>

      <section id="gallery" class="gallery"></section>
    `;

    // Event listeners
    this.$('#fsNorm').onclick = () => this.className = '';
    this.$('#fsLg').onclick = () => this.className = 'lg';
    this.$('#fsXl').onclick = () => this.className = 'xl';

    this.$('#fileIn').onchange = (e) => {
      const f = e.target.files[0];
      if (!f) return;
      const r = new FileReader();
      r.onload = () => { this.pendingDataUrl = r.result; };
      r.readAsDataURL(f);
    };

    this.$('#btnSave').onclick = async () => {
      const title = this.$('#titleIn').value.trim();
      if (!this.pendingDataUrl || !title) return alert('Kies een foto en vul een titel in.');
      await this.putPhoto({
        id: 'foto-' + Date.now(),
        title,
        location: this.$('#locIn').value.trim() || 'Onbekend',
        date: this.$('#dateIn').value || new Date().toISOString().slice(0, 10),
        description: this.$('#descIn').value.trim(),
        dataUrl: this.pendingDataUrl,
        sha256: await this.sha256(this.pendingDataUrl),
        createdAt: Date.now()
      });
      this.pendingDataUrl = null;
      this.$('#fileIn').value = '';
      this.$('#titleIn').value = '';
      this.$('#descIn').value = '';
      await this.refreshGallery();
    };

    this.$('#btnOffer').onclick = () => this.startOffer();
    this.$('#btnAnswer').onclick = () => this.acceptOfferAndCreateAnswer();
    this.$('#btnAcceptAns').onclick = () => this.acceptAnswer();
    this.$('#btnP2PSync').onclick = () => this.syncAllOverDataChannel();
    this.$('#btnSolidSync').onclick = () => this.syncSolidPod();
    this.$('#btnExportTtl').onclick = () => this.downloadFile('index.ttl', this.buildTurtle(), 'text/turtle');
  }
}

customElements.define('meekrap-album', MeekrapAlbum);
