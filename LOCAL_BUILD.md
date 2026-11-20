# Build the Processes API with its Prefect manager

Supply a wheel directory matching requirements.lock, the matching pygeoapi-prefect source and the 52North pygeoapi source at 2e04dc29b83447f87baa80a943fe79a8b20c184b. Run from the repository root with these directory variables set.

```sh
docker build --build-context dependency_cache="$WHEEL_DIR" --build-context prefect_source="$PREFECT_SOURCE" --build-context pygeoapi_source="$PYGEOAPI_SOURCE" -t processes-api .
```

## Ausführungskontext

PROCESS_DM_CONTEXT_MODE wird serverseitig beim Anlegen an den Auftrag gebunden. Der Standard exchange erhält den bestehenden serverseitigen Exchangeweg mit zusätzlicher Prüfung von Subjekt, Laufzeit und Fähigkeiten. Der Operator muss seine tatsächliche Realmzulässigkeit und die effektiven DM-Rechte belegen. Credentials werden aus der vorhandenen Authkonfiguration bezogen. Tokenwerte werden weder in Prefectparametern noch im Dateimanifest gespeichert.

request verwendet ausschließlich den noch gültigen ursprünglichen Request-Bearer. Fehlt der gültige Requestkontext, endet dieser Modus geschlossen vor jedem Exchange. Für getrennte Worker und persönliche Schedules muss exchange im serverseitigen Auftragskontext gebunden sein. Ein Worker kann einen als request gebundenen Auftrag durch eine andere Umgebungsvariable nicht erweitern. Ein Konfigurationswechsel erzeugt neue Aufträge, er verändert keine bestehenden Bindungen. Der Requestmodus setzt einen vom Operator bestätigten DM-Audiencevertrag voraus.

Die bestehende ALLOWED_ROLES-Zulassung bleibt erhalten. Anonym bleiben genau SingleExport, MultipleExport und SpatialUnitExport zugelassen. Ein abgewiesener angemeldeter Benutzer erhält über diese Namen keine zusätzliche Zulassung.

Prefect-API, interne Zustandsablage und Ergebnisverzeichnisse sind vertrauenswürdige serverseitige Infrastruktur. Sie dürfen nicht als Fachnutzerzugang oder zusätzlicher Static-Mount angeboten werden. API und Worker benötigen identische Quellbytes und konsistente Dateipfade. Der bestehende Poolname ist kommonitor-work-pool. Der Operator prüft seine tatsächliche Konfiguration. Dieser Patch startet keinen Pool und keinen Scheduler.

## Ergebnisvertrag

Neue Jobs binden Besitzer, Modus, normalisierte Eingangsherkunft und Prozessorbytes vor der Queuefreigabe. Laufzeitabrufe ergänzen die tatsächlich verwendeten Feature- und Recordkennungen sowie Wertezeiten. DM bleibt die Rechteinstanz. Historische Zahlenänderungen und zusätzliche Leserechte lösen allein keine Sicherheitssperre aus. Entzogene notwendige Beiträge, andere Recordfassungen, fehlende Herkunft und nicht prüfbare Quellen bleiben geschlossen.

Dateien werden ausschließlich aus dem autorisierten Jobmanifest ausgegeben. Pfade und lokale Provider müssen zum Jobroot passen. Shapefileausgaben enthalten eine fields.json-Zuordnung ihrer begrenzten DBF-Feldnamen. Leere GeoJSON-Collections behalten ihre Propertydefinitionen in einem zulässigen zusätzlichen schema-Member. Die bestehenden undatierten Geometrieabrufe werden beibehalten, eine Wertezeitwahl erzeugt keinen neuen datierten DM-Abruf.

Die vollständige Aufzählung ist auf 100000 Prefectobjekte je Auswahl begrenzt. Bei Überschreitung wird ein Fehler statt einer unvollständigen Trefferzahl geliefert. Es wird keine lokale Granttabelle geführt. Eine atomare Berechtigungsrevision über Prefect und DM ist nicht belegt. Bereits heruntergeladene Dateien werden nicht zurückgerufen.
