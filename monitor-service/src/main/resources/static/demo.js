const demoFeedback = document.getElementById('demo-feedback');
const demoForms = [...document.querySelectorAll('.demo form')];
let pending = false;
let kafkaStatus = null;

function renderKafka() {
  if (!kafkaStatus) return;
  document.getElementById('kafka-stop').disabled = pending || !kafkaStatus.running;
  document.getElementById('kafka-start').disabled = pending || kafkaStatus.running;
  document.getElementById('kafka-demo').textContent =
    (kafkaStatus.running ? 'Consommateur actif.' : 'Consommateur arrêté. Les philosophes publient toujours.')
    + ' Événements rattrapés sur ce scénario : ' + kafkaStatus.caughtUp + '.';
}

async function refreshKafka() {
  if (pending) return;
  try {
    const response = await fetch('/api/demo/kafka');
    if (!response.ok) throw new Error();
    const status = await response.json();
    if (!pending) {
      kafkaStatus = status;
      renderKafka();
    }
  } catch {
    document.getElementById('kafka-demo').textContent = 'État du consommateur indisponible.';
  }
}

for (const form of demoForms) {
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (pending) return;
    pending = true;
    demoForms.forEach(item => item.querySelector('button').disabled = true);
    demoFeedback.textContent = 'Scénario en cours…';
    const action = new URL(form.action).pathname.split('/').pop();
    try {
      const response = await fetch(form.action, {method: 'POST'});
      if (!response.ok) {
        const message = (response.headers.get('content-type') || '').startsWith('text/plain')
          ? await response.text() : 'Le scénario a échoué. Vérifiez que les services sont démarrés.';
        throw new Error(message);
      }
      if (action === 'locks') {
        const comparison = await response.json();
        const describe = result => 'P0 ' + (result.p0 ? 'accordé' : 'refusé')
          + ', P1 ' + (result.p1 ? 'accordé' : 'refusé');
        document.getElementById('lock-result').textContent = 'Sans verrou — ' + describe(comparison.withoutLock)
          + '. Avec verrou — ' + describe(comparison.withLock) + '.';
      } else if (action === 'STOP' || action === 'START') {
        kafkaStatus = await response.json();
      }
      if (['SLOW', 'UNAVAILABLE', 'NORMAL'].includes(action)) document.getElementById('resilience-only').checked = true;
      if (['INDEPENDENT', 'NAIVE', 'LOCKED'].includes(action)) document.getElementById('resilience-only').checked = false;
      const feedback = {
        NAIVE: 'Mode naïf lancé. Attendez le bandeau si chacun conserve sa fourchette gauche.',
        SLOW: 'Délai de 3 secondes actif. Suivez les événements RETRY et FALLBACK.',
        UNAVAILABLE: 'Les appels fourchettes reçoivent HTTP 503. Le circuit peut s’ouvrir après plusieurs échecs.',
        NORMAL: 'Superviseur rétabli. Un circuit ouvert attend avant de tester de nouveaux appels.',
        START: 'Consommateur relancé. Le compteur de rattrapage se met à jour.'
      };
      demoFeedback.textContent = feedback[action] || 'Scénario appliqué.';
      refresh();
    } catch (error) {
      demoFeedback.textContent = error.message || 'Action impossible.';
    } finally {
      pending = false;
      demoForms.forEach(item => item.querySelector('button').disabled = false);
      renderKafka();
    }
  });
}
refreshKafka();
setInterval(refreshKafka, 1000);
