'use strict';

// i18n for the demo console: EN / DE / PL / RU.
//
// The locale is detected from the browser language (navigator.languages,
// falling back to navigator.language); English is the default when there is
// no match. A manual switch in the header overrides the detected locale for
// the session. All user-visible strings live here — static markup carries
// data-i18n attributes, dynamic rendering calls t()/tp().

const I18N = {
  en: {
    'doc.title': 'MeshHub — demo console',
    'lang.switch': 'Language',
    'brand.sub': 'demo console · real transport',
    'hub.ui.link': 'MeshHub UI ↗',
    'hub.ui.link.title': 'MeshHub built-in observability UI (asks for the admin secret; see demo/run.sh output)',
    'hub.health': 'MeshHub: {state}',
    'hub.ready': 'ready',
    'hub.unavailable': 'unavailable',
    'hub.logs.hint': 'see demo/bin/logs',
    'node.client.meta': 'direct HTTP',
    'node.client.sub': 'external client',
    'node.shop.sub': 'entry point',
    'node.hub.sub': 'transport',
    'node.catalog.sub': 'products',
    'node.loyalty.sub': 'loyalty',
    'node.partner.sub': 'external org',
    'node.payments.sub': 'payments',
    'map.title': 'System map',
    'legend.inflight': 'request in flight',
    'legend.ok': 'success',
    'legend.fail': 'failure',
    'map.hint': 'The Client → Shop segment is direct HTTP (outside MeshHub visibility). All service → MeshHub → service segments (including the Catalog → Partner API chain) are real requests through MeshHub. Animation is driven by actual events from the MeshHub observability window; per-leg microsecond durations are Shop measurements — MeshHub records whole milliseconds.',
    'scenario.title': 'Scenario',
    'scenario.hint': 'Client request → Shop → parallel Catalog, Loyalty, Partner API calls through MeshHub → Payments → final response to the client.',
    'scenario.run': '▶ Run scenario',
    'scenario.running': '… running',
    'scenario.pending': 'Client request sent to Shop…',
    'scenario.failed': 'Scenario request failed: {error}',
    'scenario.total': 'total {dur}',
    'scenario.open.trace': 'open trace {id}…',
    'scenario.full.response': 'Full response',
    'scenario.leg.fail': 'failed',
    'scenario.dur.title': 'Shop measurement: full round-trip through MeshHub (microseconds); MeshHub records whole milliseconds',
    'services.title': 'Services',
    'services.hint': 'Stop = real SIGTERM: the service deregisters from MeshHub and exits. Start = new process: registration + heartbeat.',
    'services.btn.stop': 'stop',
    'services.btn.start': 'start',
    'services.not.registered': 'not in registry',
    'services.stopped': 'process stopped',
    'services.last.exit': 'last exit: {exit}',
    'services.no.push': 'no push address',
    'tabs.timeline': 'Timeline',
    'tabs.traces': 'TraceID',
    'tabs.stats': 'Statistics',
    'timeline.th.time': 'Time',
    'timeline.th.route': 'Route',
    'timeline.th.trace': 'TraceID',
    'timeline.th.status': 'Status',
    'timeline.th.duration': 'Duration',
    'timeline.th.duration.title': 'MeshHub records whole milliseconds; local calls < 1 ms show 0',
    'timeline.empty': 'No events yet. Run the scenario.',
    'trace.pick': 'Select a TraceID on the left.',
    'trace.loading': 'Loading…',
    'trace.load.failed': 'Could not load: {error}',
    'trace.none': 'No traces yet.',
    'trace.exchanges.one': '{n} exchange',
    'trace.exchanges.many': '{n} exchanges',
    'trace.failures.one': '{n} failure',
    'trace.failures.many': '{n} failures',
    'status.tooltip': 'status was not recorded — clean request path (MeshHub semantics)',
    'trace.hint': 'MeshHub\u2019s own reconstruction: records grouped by exact TraceID match (grouping, not causality). The transport knows nothing about the internal processing at destination services — only transport facts below.',
    'trace.chain.hint': 'Call chains (e.g. Shop → Catalog → Partner API) are assembled by services propagating the TraceID: every hop writes a record with the same TraceID. The transport record has no parent_id, so the order of hops inside a chain cannot be reconstructed from records — only the set of routes of one trace is visible.',
    'trace.span': 'Range:',
    'trace.maxgap': 'max observed interval:',
    'trace.gap': '{pair}: observed interval {n} ms',
    'trace.seq.title': 'Exchange sequence',
    'trace.th.interval': 'Interval from previous',
    'trace.return.note': 'The answer travels back the same way (inline in the same push call) — there is no separate record for the return leg in the transport.',
    'trace.raw.title': 'Raw records',
    'trace.th.event': 'Event',
    'trace.th.srcdst': 'Source → Destination',
    'stats.exchanges': 'exchanges',
    'stats.successful': 'successful',
    'stats.failed': 'failed',
    'stats.by.dest': 'By destination service',
    'stats.th.service': 'Service',
    'stats.th.requests': 'Requests',
    'stats.th.ok': 'OK',
    'stats.th.fail': 'Failures',
    'stats.th.avgdur': 'Avg duration',
    'stats.routes': 'Routes',
    'stats.th.route': 'Route',
    'stats.th.count': 'Count',
    'stats.note': 'Computed from real records of the MeshHub observability window received by the console in this session. Records live in MeshHub\u2019s ring window (4096, drop-oldest); under load spikes some records may be evicted.',
    'stats.note.dur': 'MeshHub records durations in whole milliseconds — local calls faster than 1 ms yield 0; microsecond-precision per-leg numbers are shown in the scenario card (Shop measurement of the full round-trip through MeshHub).',
  },

  de: {
    'doc.title': 'MeshHub — Demo-Konsole',
    'lang.switch': 'Sprache',
    'brand.sub': 'Demo-Konsole · echter Transport',
    'hub.ui.link': 'MeshHub UI ↗',
    'hub.ui.link.title': 'Eingebaute Observability-UI von MeshHub (fragt das Admin-Secret ab; siehe Ausgabe von demo/run.sh)',
    'hub.health': 'MeshHub: {state}',
    'hub.ready': 'bereit',
    'hub.unavailable': 'nicht verfügbar',
    'hub.logs.hint': 'siehe demo/bin/logs',
    'node.client.meta': 'direktes HTTP',
    'node.client.sub': 'externer Client',
    'node.shop.sub': 'Einstiegspunkt',
    'node.hub.sub': 'Transport',
    'node.catalog.sub': 'Produkte',
    'node.loyalty.sub': 'Treueprogramm',
    'node.partner.sub': 'externe Organisation',
    'node.payments.sub': 'Zahlungen',
    'map.title': 'Systemkarte',
    'legend.inflight': 'Anfrage unterwegs',
    'legend.ok': 'Erfolg',
    'legend.fail': 'Fehler',
    'map.hint': 'Das Segment Client → Shop ist direktes HTTP (außerhalb der Sicht von MeshHub). Alle Segmente Service → MeshHub → Service (einschließlich der Kette Catalog → Partner API) sind echte Anfragen über MeshHub. Die Animation wird durch reale Ereignisse aus dem MeshHub-Observability-Fenster ausgelöst; die Mikrosekunden-Dauern pro Segment sind Messungen von Shop — MeshHub zeichnet ganze Millisekunden auf.',
    'scenario.title': 'Szenario',
    'scenario.hint': 'Client-Anfrage → Shop → parallele Aufrufe von Catalog, Loyalty, Partner API über MeshHub → Payments → endgültige Antwort an den Client.',
    'scenario.run': '▶ Szenario starten',
    'scenario.running': '… läuft',
    'scenario.pending': 'Client-Anfrage an Shop gesendet…',
    'scenario.failed': 'Anfrage des Szenarios fehlgeschlagen: {error}',
    'scenario.total': 'gesamt {dur}',
    'scenario.open.trace': 'Trace {id} öffnen…',
    'scenario.full.response': 'Vollständige Antwort',
    'scenario.leg.fail': 'fehlgeschlagen',
    'scenario.dur.title': 'Shop-Messung: kompletter Round-Trip über MeshHub (Mikrosekunden); MeshHub zeichnet ganze Millisekunden auf',
    'services.title': 'Dienste',
    'services.hint': 'Stopp = echtes SIGTERM: der Service deregistriert sich bei MeshHub und endet. Start = neuer Prozess: Registrierung + Heartbeat.',
    'services.btn.stop': 'Stopp',
    'services.btn.start': 'Start',
    'services.not.registered': 'nicht im Register',
    'services.stopped': 'Prozess beendet',
    'services.last.exit': 'letzter Exit: {exit}',
    'services.no.push': 'keine Push-Adresse',
    'tabs.timeline': 'Timeline',
    'tabs.traces': 'TraceID',
    'tabs.stats': 'Statistik',
    'timeline.th.time': 'Zeit',
    'timeline.th.route': 'Route',
    'timeline.th.trace': 'TraceID',
    'timeline.th.status': 'Status',
    'timeline.th.duration': 'Dauer',
    'timeline.th.duration.title': 'MeshHub zeichnet ganze Millisekunden auf; lokale Aufrufe < 1 ms ergeben 0',
    'timeline.empty': 'Noch keine Ereignisse. Szenario starten.',
    'trace.pick': 'Links eine TraceID auswählen.',
    'trace.loading': 'Wird geladen…',
    'trace.load.failed': 'Laden fehlgeschlagen: {error}',
    'trace.none': 'Noch keine Traces.',
    'trace.exchanges.one': '{n} Austausch',
    'trace.exchanges.many': '{n} Austausche',
    'trace.failures.one': '{n} Fehler',
    'trace.failures.many': '{n} Fehler',
    'status.tooltip': 'Status wurde nicht aufgezeichnet — sauberer Anfragepfad (MeshHub-Semantik)',
    'trace.hint': 'Rekonstruktion selbst von MeshHub: Gruppierung von Einträgen nach exakter Übereinstimmung der TraceID (Gruppierung, nicht Kausalität). Der Transport weiß nichts über die interne Verarbeitung in den Ziel-Services — unten stehen nur Transport-Fakten.',
    'trace.chain.hint': 'Aufrufketten (z. B. Shop → Catalog → Partner API) entstehen, weil Services die TraceID durchreichen: jedes Glied schreibt einen Eintrag mit derselben TraceID. Der Transport-Eintrag enthält kein parent_id, daher lässt sich die Reihenfolge der Glieder einer Kette aus den Einträgen nicht rekonstruieren — sichtbar ist nur die Menge der Routen eines Traces.',
    'trace.span': 'Spanne:',
    'trace.maxgap': 'max. beobachtetes Intervall:',
    'trace.gap': '{pair}: beobachtetes Intervall {n} ms',
    'trace.seq.title': 'Austausch-Reihenfolge',
    'trace.th.interval': 'Intervall zum vorherigen',
    'trace.return.note': 'Die Antwort kommt denselben Weg zurück (inline im selben Push-Aufruf) — für das Rücksegment gibt es im Transport keinen eigenen Eintrag.',
    'trace.raw.title': 'Roh-Einträge',
    'trace.th.event': 'Ereignis',
    'trace.th.srcdst': 'Source → Destination',
    'stats.exchanges': 'Austausche',
    'stats.successful': 'erfolgreich',
    'stats.failed': 'fehlgeschlagen',
    'stats.by.dest': 'Nach Ziel-Service',
    'stats.th.service': 'Service',
    'stats.th.requests': 'Anfragen',
    'stats.th.ok': 'OK',
    'stats.th.fail': 'Fehler',
    'stats.th.avgdur': 'Ø Dauer',
    'stats.routes': 'Routen',
    'stats.th.route': 'Route',
    'stats.th.count': 'Anzahl',
    'stats.note': 'Berechnet aus echten Einträgen des MeshHub-Observability-Fensters, die die Konsole in dieser Sitzung erhalten hat. Einträge liegen im Ringfenster von MeshHub (4096, drop-oldest); bei Lastspitzen können Einträge verdrängt werden.',
    'stats.note.dur': 'MeshHub zeichnet Dauern in ganzen Millisekunden auf — lokale Aufrufe unter 1 ms ergeben 0; Dauern mit Mikrosekundengenanigkeit zeigt die Szenariokarte (Shop-Messung des kompletten Round-Trips über MeshHub).',
  },

  pl: {
    'doc.title': 'MeshHub — konsola demo',
    'lang.switch': 'Język',
    'brand.sub': 'konsola demo · prawdziwy transport',
    'hub.ui.link': 'MeshHub UI ↗',
    'hub.ui.link.title': 'Wbudowany interfejs observability MeshHub (prosi o admin secret; patrz wynik demo/run.sh)',
    'hub.health': 'MeshHub: {state}',
    'hub.ready': 'gotowy',
    'hub.unavailable': 'niedostępny',
    'hub.logs.hint': 'zobacz demo/bin/logs',
    'node.client.meta': 'bezpośredni HTTP',
    'node.client.sub': 'zewnętrzny klient',
    'node.shop.sub': 'punkt wejścia',
    'node.hub.sub': 'transport',
    'node.catalog.sub': 'produkty',
    'node.loyalty.sub': 'lojalność',
    'node.partner.sub': 'zewnętrzna organizacja',
    'node.payments.sub': 'płatności',
    'map.title': 'Mapa systemu',
    'legend.inflight': 'żądanie w locie',
    'legend.ok': 'sukces',
    'legend.fail': 'błąd',
    'map.hint': 'Segment Client → Shop to bezpośredni HTTP (poza zasięgiem widoczności MeshHub). Wszystkie segmenty serwis → MeshHub → serwis (włącznie z łańcuchem Catalog → Partner API) to prawdziwe żądania przez MeshHub. Animacja jest napędzana rzeczywistymi wydarzeniami z okna observability MeshHub; mikrosekundowe czasy segmentów to pomiary Shop — MeshHub zapisuje pełne milisekundy.',
    'scenario.title': 'Scenariusz',
    'scenario.hint': 'Żądanie klienta → Shop → równoległe wywołania Catalog, Loyalty, Partner API przez MeshHub → Payments → ostateczna odpowiedź dla klienta.',
    'scenario.run': '▶ Uruchom scenariusz',
    'scenario.running': '… wykonywanie',
    'scenario.pending': 'Wysłano żądanie klienta do Shop…',
    'scenario.failed': 'Nie udało się wykonać żądania scenariusza: {error}',
    'scenario.total': 'razem {dur}',
    'scenario.open.trace': 'otwórz trace {id}…',
    'scenario.full.response': 'Pełna odpowiedź',
    'scenario.leg.fail': 'nieudane',
    'scenario.dur.title': 'Pomiar Shop: pełny round-trip przez MeshHub (mikrosekundy); MeshHub zapisuje pełne milisekundy',
    'services.title': 'Serwisy',
    'services.hint': 'Stop = prawdziwy SIGTERM: serwis wyrejestrowuje się z MeshHub i kończy. Start = nowy proces: rejestracja + heartbeat.',
    'services.btn.stop': 'Stop',
    'services.btn.start': 'Start',
    'services.not.registered': 'nie w rejestrze',
    'services.stopped': 'proces zatrzymany',
    'services.last.exit': 'ostatnie wyjście: {exit}',
    'services.no.push': 'brak adresu push',
    'tabs.timeline': 'Oś czasu',
    'tabs.traces': 'TraceID',
    'tabs.stats': 'Statystyki',
    'timeline.th.time': 'Czas',
    'timeline.th.route': 'Trasa',
    'timeline.th.trace': 'TraceID',
    'timeline.th.status': 'Status',
    'timeline.th.duration': 'Czas trwania',
    'timeline.th.duration.title': 'MeshHub zapisuje pełne milisekundy; lokalne wywołania < 1 ms dają 0',
    'timeline.empty': 'Brak wydarzeń. Uruchom scenariusz.',
    'trace.pick': 'Wybierz TraceID po lewej.',
    'trace.loading': 'Ładowanie…',
    'trace.load.failed': 'Nie udało się załadować: {error}',
    'trace.none': 'Brak trace.',
    'trace.exchanges.one': '{n} wymiana',
    'trace.exchanges.few': '{n} wymiany',
    'trace.exchanges.many': '{n} wymian',
    'trace.failures.one': '{n} błąd',
    'trace.failures.few': '{n} błędy',
    'trace.failures.many': '{n} błędów',
    'status.tooltip': 'status nie został zapisany — czysta ścieżka żądania (semantyka MeshHub)',
    'trace.hint': 'Rekonstrukcja samego MeshHub: grupowanie zapisów po dokładnym zgodnym TraceID (grupowanie, nie przyczynowość). Transport nie wie o wewnętrznej obróbce w serwisach docelowych — poniżej tylko fakty transportu.',
    'trace.chain.hint': 'Łańcuchy wywołań (np. Shop → Catalog → Partner API) powstają przez propagację TraceID serwisami: każde ogniwo zapisuje rekord z tym samym TraceID. Zapis transportu nie ma parent_id, więc kolejności ogniw w łańcuchu nie da się odtworzyć z zapisów — widać tylko zbiór tras jednego trace.',
    'trace.span': 'Zakres:',
    'trace.maxgap': 'maks. zaobserwowany interwał:',
    'trace.gap': '{pair}: zaobserwowany interwał {n} ms',
    'trace.seq.title': 'Sekwencja wymian',
    'trace.th.interval': 'Interwał od poprzedniego',
    'trace.return.note': 'Odpowiedź wraca tą samą drogą (inline w tym samym pushu) — dla powrotnego segmentu nie ma oddzielnego zapisu w transporcie.',
    'trace.raw.title': 'Zapisy surowe',
    'trace.th.event': 'Wydarzenie',
    'trace.th.srcdst': 'Source → Destination',
    'stats.exchanges': 'wymiany',
    'stats.successful': 'udane',
    'stats.failed': 'nieudane',
    'stats.by.dest': 'wg serwisu docelowego',
    'stats.th.service': 'Serwis',
    'stats.th.requests': 'Żądań',
    'stats.th.ok': 'OK',
    'stats.th.fail': 'Błędów',
    'stats.th.avgdur': 'Śr. czas trwania',
    'stats.routes': 'Trasy',
    'stats.th.route': 'Trasa',
    'stats.th.count': 'Liczba',
    'stats.note': 'Liczone z prawdziwych zapisów okna observability MeshHub, które konsola odebrała w tej sesji. Zapisy żyją w pierścieniowym oknie MeshHub (4096, drop-oldest); przy szczytach obciążenia część zapisów może być wypierana.',
    'stats.note.dur': 'MeshHub zapisuje czasy w pełnych milisekundach — lokalne wywołania szybsze niż 1 ms dają 0; czasy z dokładnością do mikrosekund pokazuje karta scenariusza (pomiar Shop pełnego round-tripu przez MeshHub).',
  },

  ru: {
    'doc.title': 'MeshHub — демо-консоль',
    'lang.switch': 'Язык',
    'brand.sub': 'демо-консоль · реальный транспорт',
    'hub.ui.link': 'MeshHub UI ↗',
    'hub.ui.link.title': 'Встроенный observability UI самого MeshHub (потребует admin secret; см. вывод demo/run.sh)',
    'hub.health': 'MeshHub: {state}',
    'hub.ready': 'готов',
    'hub.unavailable': 'недоступен',
    'hub.logs.hint': 'см. demo/bin/logs',
    'node.client.meta': 'прямой HTTP',
    'node.client.sub': 'внешний клиент',
    'node.shop.sub': 'входная точка',
    'node.hub.sub': 'транспорт',
    'node.catalog.sub': 'товары',
    'node.loyalty.sub': 'бонусы',
    'node.partner.sub': 'внешняя организация',
    'node.payments.sub': 'платежи',
    'map.title': 'Карта системы',
    'legend.inflight': 'запрос в полёте',
    'legend.ok': 'успех',
    'legend.fail': 'отказ',
    'map.hint': 'Сегмент Client → Shop — прямой HTTP (вне зоны видимости MeshHub). Все сегменты сервис → MeshHub → сервис (включая цепочку Catalog → Partner API) — реальные запросы через MeshHub. Анимация запускается фактическими событиями из observability-окна MeshHub; микросекундные длительности плеч — замер Shop, в записях MeshHub — целые миллисекунды.',
    'scenario.title': 'Сценарий',
    'scenario.hint': 'Клиентский запрос → Shop → параллельные вызовы Catalog, Loyalty, Partner API через MeshHub → Payments → итоговый ответ клиенту.',
    'scenario.run': '▶ Запустить сценарий',
    'scenario.running': '… выполняется',
    'scenario.pending': 'Клиентский запрос отправлен в Shop…',
    'scenario.failed': 'Сценарный запрос не выполнен: {error}',
    'scenario.total': 'итого {dur}',
    'scenario.open.trace': 'открыть трейс {id}…',
    'scenario.full.response': 'Полный ответ',
    'scenario.leg.fail': 'отказ',
    'scenario.dur.title': 'замер Shop: полный round-trip через MeshHub (микросекунды); MeshHub пишет целые миллисекунды',
    'services.title': 'Сервисы',
    'services.hint': 'Остановка = реальный SIGTERM: сервис deregister-ится из MeshHub и завершается. Запуск = новый процесс: регистрация + heartbeat.',
    'services.btn.stop': 'стоп',
    'services.btn.start': 'старт',
    'services.not.registered': 'нет в реестре',
    'services.stopped': 'процесс остановлен',
    'services.last.exit': 'последний выход: {exit}',
    'services.no.push': 'без push-адреса',
    'tabs.timeline': 'Таймлайн',
    'tabs.traces': 'TraceID',
    'tabs.stats': 'Статистика',
    'timeline.th.time': 'Время',
    'timeline.th.route': 'Маршрут',
    'timeline.th.trace': 'TraceID',
    'timeline.th.status': 'Статус',
    'timeline.th.duration': 'Длительность',
    'timeline.th.duration.title': 'MeshHub пишет целые миллисекунды; локальные вызовы < 1 мс — 0',
    'timeline.empty': 'Событий пока нет. Запустите сценарий.',
    'trace.pick': 'Выберите TraceID слева.',
    'trace.loading': 'Загрузка…',
    'trace.load.failed': 'Не удалось загрузить: {error}',
    'trace.none': 'Трейсов пока нет.',
    'trace.exchanges.one': '{n} обмен',
    'trace.exchanges.few': '{n} обмена',
    'trace.exchanges.many': '{n} обменов',
    'trace.failures.one': '{n} отказ',
    'trace.failures.few': '{n} отказа',
    'trace.failures.many': '{n} отказов',
    'status.tooltip': 'статус не записывался — успешный путь запроса (семантика MeshHub)',
    'trace.hint': 'Реконструкция самого MeshHub: группировка записей по точному совпадению TraceID (это группировка, а не причинно-следственная связь). Транспорт не знает о внутренней обработке запросов целевыми сервисами — ниже только транспортные факты.',
    'trace.chain.hint': 'Цепочки вызовов (например Shop → Catalog → Partner API) собираются пробросом TraceID сервисами: каждое звено пишет запись с тем же TraceID. parent_id в записи транспорта нет, поэтому порядок звеньев внутри цепочки по записям не восстанавливается — видно множество маршрутов одного трейса.',
    'trace.span': 'Диапазон:',
    'trace.maxgap': 'максимальный наблюдаемый интервал:',
    'trace.gap': '{pair}: наблюдаемый интервал {n} ms',
    'trace.seq.title': 'Последовательность обменов',
    'trace.th.interval': 'Интервал от предыдущего',
    'trace.return.note': 'Ответ проходит тем же путём в обратную сторону (inline в том же push-вызове) — отдельной записи на обратное плечо в транспорте нет.',
    'trace.raw.title': 'Сырые записи',
    'trace.th.event': 'Событие',
    'trace.th.srcdst': 'Source → Destination',
    'stats.exchanges': 'обменов',
    'stats.successful': 'успешных',
    'stats.failed': 'неуспешных',
    'stats.by.dest': 'По целевым сервисам',
    'stats.th.service': 'Сервис',
    'stats.th.requests': 'Запросов',
    'stats.th.ok': 'OK',
    'stats.th.fail': 'Отказов',
    'stats.th.avgdur': 'Средняя длит.',
    'stats.routes': 'Маршруты',
    'stats.th.route': 'Маршрут',
    'stats.th.count': 'Кол-во',
    'stats.note': 'Считается по реальным записям observability-окна MeshHub, полученным консолью в этой сессии. Записи хранятся в кольцевом окне MeshHub (4096, drop-oldest); при пиках нагрузки часть записей может вытесняться.',
    'stats.note.dur': 'Длительности MeshHub пишет целыми миллисекундами — локальные вызовы быстрее 1 мс дают 0; помикросекундную точность по плечам показывает карточка сценария (замер Shop, полный round-trip через MeshHub).',
  },
};

// --- locale state -----------------------------------------------------------------

const I18N_SUPPORTED = ['en', 'de', 'pl', 'ru'];
let currentLocale = 'en';

// Plural-form selection per locale (forms: one | few | many).
const PLURAL_RULES = {
  en: n => (n === 1 ? 'one' : 'many'),
  de: n => (n === 1 ? 'one' : 'many'),
  pl: n => {
    if (n === 1) return 'one';
    const m10 = n % 10, m100 = n % 100;
    if (m10 >= 2 && m10 <= 4 && (m100 < 12 || m100 > 14)) return 'few';
    return 'many';
  },
  ru: n => {
    const m10 = n % 10, m100 = n % 100;
    if (m10 === 1 && m100 !== 11) return 'one';
    if (m10 >= 2 && m10 <= 4 && (m100 < 12 || m100 > 14)) return 'few';
    return 'many';
  },
};

// t returns the localized string for key; {name} placeholders are replaced
// from params. Missing keys fall back to English, then to the key itself.
function t(key, params) {
  const dict = I18N[currentLocale] || I18N.en;
  let s = dict[key];
  if (s == null) s = I18N.en[key];
  if (s == null) return key;
  if (params) {
    for (const k in params) s = s.split('{' + k + '}').join(String(params[k]));
  }
  return s;
}

// tp returns a plural-aware string: key.one / key.few / key.many are chosen
// by the current locale's rules (falling back to key.many, then key.one).
function tp(key, n, params) {
  const rules = PLURAL_RULES[currentLocale] || PLURAL_RULES.en;
  const form = rules(n);
  const dict = I18N[currentLocale] || I18N.en;
  const s = dict[key + '.' + form] != null ? dict[key + '.' + form]
    : dict[key + '.many'] != null ? dict[key + '.many']
    : dict[key + '.one'] != null ? dict[key + '.one']
    : I18N.en[key + '.many'] != null ? I18N.en[key + '.many'] : key;
  const p = Object.assign({ n: n }, params || {});
  return t2(s, p);
}

function t2(s, params) {
  if (!params) return s;
  for (const k in params) s = s.split('{' + k + '}').join(String(params[k]));
  return s;
}

// detectLocale picks the browser language: first match of navigator.languages
// (or navigator.language) among the supported locales; English by default.
function detectLocale() {
  const candidates = [];
  if (navigator.languages && navigator.languages.length) {
    for (const c of navigator.languages) candidates.push(c);
  }
  if (navigator.language) candidates.push(navigator.language);
  for (const c of candidates) {
    const base = String(c).toLowerCase().split('-')[0];
    if (I18N_SUPPORTED.indexOf(base) >= 0) return base;
  }
  return 'en';
}

// applyI18nStatic translates the static markup: elements carry data-i18n
// (text content) and data-i18n-title (tooltip). Also sets <html lang> and
// the document title.
function applyI18nStatic() {
  document.documentElement.lang = currentLocale;
  document.title = t('doc.title');
  document.querySelectorAll('[data-i18n]').forEach(el2 => {
    el2.textContent = t(el2.getAttribute('data-i18n'));
  });
  document.querySelectorAll('[data-i18n-title]').forEach(el2 => {
    el2.setAttribute('title', t(el2.getAttribute('data-i18n-title')));
  });
}

// setLocale switches the locale and re-renders everything: static markup plus
// the dynamic parts (app.js registers onLocaleChanged).
function setLocale(loc) {
  if (I18N_SUPPORTED.indexOf(loc) < 0) loc = 'en';
  currentLocale = loc;
  applyI18nStatic();
  const sel = document.getElementById('lang-select');
  if (sel && sel.value !== loc) sel.value = loc;
  if (typeof onLocaleChanged === 'function') onLocaleChanged();
}

// initI18n runs once at load: detect the browser locale, translate static
// markup, wire the header switcher.
function initI18n() {
  currentLocale = detectLocale();
  applyI18nStatic();
  const sel = document.getElementById('lang-select');
  if (sel) {
    sel.value = currentLocale;
    sel.addEventListener('change', () => setLocale(sel.value));
  }
}

initI18n();