# partageonsleau-orchestration

Orchestrateur TypeScript pour récupérer des données métier (connecteurs externes), les normaliser, puis les envoyer vers la plateforme Partageons l'eau (PLE). Le service expose une API HTTP, planifie des jobs et traite les webhooks PLE via **Redis** et **BullMQ**.

## Objectif du job « pull »

Le job `pull-updated-data` enchaîne :

1. sélection du compte de service configuré par `CLIENT_ID` (ou des comptes fictifs en mode local) ;
2. obtention d'un jeton opaque de compte de service auprès de l'API ;
3. récupération de la liste des déclarants renvoyée par l'API ;
4. pour chaque déclarant, récupération des contextes et points avec ce même jeton ;
5. exécution du connecteur associé à chaque point ;
6. normalisation du payload et envoi vers PLE (`ingest`) lorsque l’API est configurée.

Un second job, `process-declaration`, traite les déclarations déposées sur PLE (fichiers, points associés) après réception d’un webhook signé.

## Stack

- **Node.js** (version dans [`.nvmrc`](.nvmrc)) + **TypeScript** (ESM, `NodeNext`)
- **Express** 5 — API HTTP et webhooks
- **BullMQ** + **ioredis** — files d’attente et workers
- **Sentry** (`@sentry/node`, profiling) — erreurs et traces (optionnel via `SENTRY_DSN`)
- **moment**, **xlsx** — utilitaires métier (ex. traitement de déclarations)
- **ESLint** + **Prettier** — analyse et formatage (script `lint`)

## Monitoring BullMQ (optionnel)

Le dashboard BullBoard est disponible sur `/admin/queues` si `BULLBOARD_PASSWORD` est renseigné.

## Prérequis

- **Redis** accessible (obligatoire au démarrage). En local : `docker compose up -d` — Redis écoute sur le port **6380** (mappé depuis 6379 dans le conteneur), cohérent avec `REDIS_URL` dans `.env.example`.

## Installation

Utiliser les versions définies dans `.nvmrc` et dans le champ `packageManager`
de [`package.json`](package.json).

```bash
nvm use
npm ci
```

Ne pas utiliser `--force` ni `--legacy-peer-deps`. Réexaminer les scripts
d'installation autorisés dans `allowScripts` lors des mises à jour.

## Configuration

Copier `.env.example` vers `.env` et renseigner les variables.

| Variable | Rôle |
|----------|------|
| `PORT` | Port HTTP du serveur (défaut : `4000`) |
| `REDIS_URL` | URL Redis pour BullMQ (ex. `redis://localhost:6380`) |
| `REDIS_TLS_CA_FILE_PATH` | CA pour Redis TLS si besoin |
| `PLE_BASE_URL` | URL de base de l’API PLE |
| `CLIENT_ID` / `CLIENT_SECRET` | Identifiants du compte de service PLE, échangés contre un jeton opaque |
| `PLE_WEBHOOK_SECRET` | Secret HMAC pour valider `X-PLE-Signature` sur `/hooks/declarations` |
| `PLE_WEBHOOK_BEHIND_PROXY` | Réglé à `1` par les images déployées derrière l’entrée Scaleway. En accès direct, laisser à `0` pour utiliser l’adresse de la connexion. |
| `WILLIE_API_TOKEN` | Bearer pour l’API Willie |
| `ORANGE_LIVE_OBJECTS_API_KEY` | Clé API Orange Live Objects |
| `EVELER_API_IDENTIFIER` / `EVELER_API_SECRET` | Identifiants secrets Eveler ; leur présence active les points Eveler du pull quotidien |
| `EVELER_API_BASE_URL` | Origine autorisée Eveler : `https://api.eveler.pro` uniquement |
| `SENTRY_DSN` / `SENTRY_ENV` | Télémétrie Sentry (optionnel) |
| `BULLBOARD_PASSWORD` | Mot de passe pour activer BullBoard (dashboard BullMQ) |

**Mode PLE** : si `PLE_BASE_URL`, `CLIENT_ID` et `CLIENT_SECRET` sont tous renseignés, le client appelle l’API réelle (tokens, déclarants, contextes, `ingest`). Sinon, les réponses sont tirées de `mock_responses.ts` et l’ingestion ne fait qu’un log (pas d’appel HTTP).

**CA Redis des images déployées** : le Dockerfile charge `deploy/certs/${ENV_NAME}/redis-ca.pem` et refuse de construire l’image si ce fichier est absent ou vide. Ce certificat doit provenir de l’instance Redis de l’environnement ciblé, jamais d’un autre environnement. Dans le conteneur, `REDIS_TLS_CA_FILE_PATH` doit pointer vers `/usr/local/share/ca-certificates/scw-redis-ca.crt`.

## Scripts

- `npm run dev` — serveur TypeScript auto-reloadable avec chargement de `.env` (`node --env-file=.env --watch --import tsx index.ts`)
- `npm run build` — compilation vers `dist/`
- `npm run start` — exécution de `dist/index.js` (nécessite un build préalable)
- `npm run check` — `tsc --noEmit`
- `npm run lint` / `npm run lint:fix` — ESLint et Prettier
- `npm test` — tests unitaires avec le lanceur de tests Node.js et `tsx`
- `npm run replay:declaration -- <code-ou-uuid> --env-file .env` — relance directement le traitement d'une déclaration sur l'API configurée ; vérifier la cible avant exécution, ce traitement écrit des données

## Vérifications et maintenance

```bash
npm audit --include=dev --audit-level=low
npm audit --omit=dev --audit-level=low
npm run check
npm run lint
npm test
npm run build
```

Les imports sont testés sur des fixtures CSV/XLS/XLSX, sans connecteur réel.
Les tests de compatibilité BullMQ 5/6 nécessitent `QUEUE_INTEGRATION_TESTS=1`
et un `REDIS_URL` vers un Redis local jetable, base 1 ou 2. Chaque essai utilise
un préfixe aléatoire. L'alias `bullmq-v5` est réservé aux tests et absent de
l'image finale ; ioredis utilise RESP2.

Ces tests ne remplacent pas la recette des connecteurs externes. Pour les contrôles
CI et le déploiement, voir le
[guide commun des pipelines](https://github.com/MTES-MCT/prelevements-deau-api/blob/testing/docs/pipelines.md).

## API HTTP

| Méthode | Chemin | Description |
|---------|--------|-------------|
| `GET` | `/health` | Santé du service (`{ ok: true }`) |
| `POST` | `/hooks/declarations` | Webhook PLE : corps `{ "event": "declaration.uploaded", "declarationId": "..." }`, en-tête `X-PLE-Signature` (HMAC-SHA256 hex du corps brut, secret `PLE_WEBHOOK_SECRET`) |
| `POST` | `/hooks/declarations/validate?type=<format>` | Contrôle d’un fichier Réunion avant dépôt. Le corps est le fichier brut en `application/octet-stream`. La signature HMAC-SHA256 hexadécimale couvre le format, un saut de ligne et les octets du fichier. |

Le webhook limite à 120 les requêtes échouées ou en cours par minute, par adresse source et par instance. Les livraisons réussies libèrent leur place. Une réponse HTTP 429 indique le délai de reprise dans `Retry-After`.

## Files et planification

- **`pull-updated-data`** : planifié chaque jour à **03:00** (cron `0 0 3 * * *` côté BullMQ, sans fuseau explicite). Aucun déclenchement HTTP public ; le scheduler enfile directement le job. Le traitement nécessite un worker actif.
- **`process-declaration`** : enfilement depuis le webhook déclarations (idempotence par `jobId` dérivé de `declarationId`).

Les workers tournent dans le même processus que le serveur HTTP (concurrence **1** par file).

### GIDAF PDO

Le job `pull-gidaf-pdo` demande à PE les ICPE Géorisques du territoire, puis récupère auprès de GIDAF le classeur annuel PDO de chaque établissement. Le connecteur historique `gidaf` traite les fichiers « Cadres » et « Prélèvements » déposés manuellement.

Sur un point de rejet aval, le paramètre SANDRE 1552 « Volume moyen journalier » exprimé en m³/j donne un volume en m³ pour chaque jour de la période, bornes incluses. Une moyenne de 848 m³/j du 1er au 31 janvier donne 31 volumes de 848 m³, soit 26 288 m³. Chaque volume conserve les dates de la période source. Une date isolée couvre un seul jour.

**Simulation sur le SAGE Bièvre–Liers–Valloire**

```sh
npm run gidaf:pdo -- --env-file .env --zone sage-SAGE06025 --annee 2026
```

L’option `--sortie bilan.json` conserve le bilan dans un nouveau fichier après la collecte. Le JSON précise le mode (`dry-run` ou `apply`), la répartition des anomalies Géorisques par motif et distingue les classeurs traités, les sites inconnus de GIDAF, les sites sans analyse et les années indisponibles. Il indique les créations et corrections prévues par PE et leur incidence en m³. Les erreurs techniques laissent une entrée dans `pending` et entraînent un code de sortie non nul. Pour rejouer une ICPE, ajouter `--site 0010400024`. Cette option peut être répétée. Pour enregistrer les résultats sur l’API ciblée par `PLE_BASE_URL`, ajouter `--apply`. La commande fonctionne également sans Redis.

Dans l’image de l’orchestrateur, la commande compilée fonctionne directement avec Node et les variables de l’environnement. Pour vérifier l’accès du réseau de testing avant activation, utiliser cette commande de simulation dans un job ponctuel utilisant la même sortie réseau que le worker.

```sh
node dist/scripts/gidaf-pdo.js --zone sage-SAGE06025 --annee 2026 --site 0010400024 --dry-run
```

Autoriser au préalable le compte de service sur la zone dans PE. L’API GIDAF vérifie l’IP de sortie. L’authentification PE utilise `CLIENT_ID` et `CLIENT_SECRET`.

La planification est désactivée par défaut. Avec `GIDAF_PDO_ENABLED=true`, le worker applique la collecte à 5 h 15 (Europe/Paris) sur les zones de `GIDAF_PDO_ZONES` (codes ou UUID séparés par des virgules, BLV par défaut). Le dimanche, il relit également l’année précédente si le fournisseur la propose. Avec une sélection explicite de workers, inclure `pull-gidaf-pdo` dans `WORKER_JOBS`.

Les téléchargements sont limités à trois simultanés et quatre départs par seconde. Chaque établissement est acquitté par PE avant d’être compté. Le statut « année indisponible » est contrôlé pour chaque établissement de la sélection. Lors d’un nouvel essai BullMQ, le job reprend les sites restants. Un quota GIDAF persistant suspend le passage. Le délai de reprise annoncé par le fournisseur est respecté. Les trente derniers bilans quotidiens sont consultables dans la file `pull-gidaf-pdo` de Bull Board, pendant trente jours au maximum. Un classeur manquant ou illisible ne retire aucune mesure déjà enregistrée.

### Rives et Eaux (Calypso)

Le job dédié `pull-rives-et-eaux` est désactivé par défaut. Il s'active avec
`RIVES_ET_EAUX_ENABLED=true`, `RIVES_ET_EAUX_API_KEY` en variable secrète et les
identifiants PLE habituels. `RIVES_ET_EAUX_BASE_URL` vaut par défaut
`https://services.riveseteaux.fr` ; `RIVES_ET_EAUX_TIMEZONE` doit être `Europe/Paris`.
La clé fournisseur ne doit figurer ni dans les paramètres des exploitations ni dans Git.

Chaque jour à **03:30 Europe/Paris**, le job attend **15 jours calendaires** après
la date du relevé et relit les **15 journées précédant cette borne**, soit
**[J−30, J−15[** avec des bornes à minuit en Europe/Paris. Par exemple, le
13 octobre 2026, il interroge du 13 septembre inclus au 28 septembre exclu.
La date de référence est fixée au démarrage du job, avec un appel
`/api/public/Calypso/Export` par journée pour tous les compteurs.
Ce délai repose sur le champ fournisseur `Date` (date du relevé) : aucune date
de publication ou de dernière correction distincte n'est disponible.
`dateDebut` et `dateFin` portent les dates locales des deux minuits consécutifs.
Les relevés datés à J−15 ou après sont écartés avant ingestion, y compris si le
fournisseur les renvoie à une borne inclusive. Les données déjà importées sont
conservées. La relecture permet de récupérer les corrections des relevés anciens ;
une interruption de plus de 15 jours nécessite un rattrapage ciblé.
Les doublons identiques aux bornes inclusives sont éliminés ; les observations
contradictoires et lignes malformées sont conservées. Le connecteur traduit seul
le format Calypso vers des relevés génériques : `externalId`, `observedAt`, `index`
décimal, `status`, `reason`, `quality`, `origin` et preuve originale `raw`.
Les codes A/B/C/D/E/X donnent un relevé admissible ; Y/W/Z et les codes inconnus
donnent `status: INVALID`. Les timestamps locaux originaux restent dans `raw`,
avec leur conversion UTC exacte ; les heures ambiguës ou inexistantes donnent
`observedAt: null` et sont retransmises dans chaque fenêtre concernée.
Aucune répartition, arrondi au quart d'heure ou reconstruction de volume n'est faite ici.

Le client générique `MeterReadingsClient` lit
`GET /service-accounts/meter-streams?provider=rives-et-eaux&scope=epidropt`.
Sans flux autorisé, aucun appel fournisseur n'est effectué. Les lots sont envoyés à
`POST /service-accounts/meter-readings/ingestions`, avec `provider`, `scope` et le
mode `LIVE` ; seul un
accusé `persisted: true`, avec le nombre reçu et le checkpoint de la fenêtre,
permet de passer à la journée suivante. L'API conserve le checkpoint durable,
filtre les compteurs autorisés et décide de la publication selon les affectations,
statuts normalisés et conflits. L'API ne connaît ni Calypso, ni ses codes qualité,
ni son fuseau horaire. Les dates antérieures à l'activation sont conservées à l'état brut.

Un échec fournisseur ou PLE fait échouer le job (trois tentatives BullMQ, délai
exponentiel). Les requêtes natives `fetch` conservent la configuration du proxy,
ont un timeout et refusent les redirections ; les erreurs n'exposent ni clé ni
corps des réponses. L'ingestion PLE attend au maximum 150 secondes, pour couvrir
les 20 secondes d'acquisition et les 120 secondes d'exécution de sa transaction
avec une marge de transport. L'authentification et le contexte restent bornés à
60 secondes, les appels au fournisseur à 30 secondes. Le nouveau chemin ne passe
pas par le connecteur générique par PP et n'applique pas `connector.rate`.

### Rejeu Willie depuis un cache contrôlé

Le pull Willie reprend chaque module à son propre curseur. Les consommations
nulles restent absentes ; zéro reste une valeur valide. Les journées fournisseur
(`dateTime: YYYY-MM-DD`) sont transportées avec des périodes explicites UTC
`[J 00:00, J+1 00:00)`, conformément à l'historique. Le taux enregistré est
transmis à l'API, qui applique la répartition. `SKIP_CONFLICTING_VALUES` complète
les périodes manquantes et conserve les valeurs existantes, même si le fournisseur
les a corrigées. Un accusé absent ou incohérent fait échouer le pull.

Seules les journées terminées en `Europe/Paris` sont admises. La borne est figée
avant chaque requête, même si la réponse arrive après minuit ; les journées en
cours ou futures sont exclues. Si un ancien lot a avancé le curseur trop loin,
le pull relit le dernier jour clos sans écraser l'existant. Les anciennes valeurs
importées avant la fin d'une journée restent donc inchangées : leur correction
éventuelle nécessite une décision et une reprise distinctes.

Le rejeu manuel cible un seul connecteur et son déclarant, sans démarrer de
worker ni appeler Willie. Préparer préalablement un cache privé hors Git :
`STATION_UUID.response.json` contient la réponse fournisseur brute et
`STATION_UUID.metadata.json` sa provenance, sa fenêtre et son SHA-256. Le contrat
de validation est défini dans [`src/jobs/replay-willie.ts`](src/jobs/replay-willie.ts).
La fenêtre comporte au plus 366 jours calendaires complets ; la fin est exclue.
Les bornes de collecte fournisseur peuvent être en Europe/Paris : elles ne
modifient pas la convention UTC des périodes conservées dans l'API.

La préparation lit le contexte autorisé dans PLE et produit un plan sans ingérer :

```bash
node --import tsx scripts/replay-willie.ts --target testing \
  --env-file /private/testing.env --connector CONNECTOR_UUID \
  --declarant DECLARANT_UUID --start 2026-01-01 --end 2026-02-01 \
  --cache-dir /private/willie-cache --report /private/willie-plan.json
```

Vérifier les identités, le taux, les jours proposés et les chevauchements avant
d'appliquer le plan approuvé avec son empreinte exacte :

```bash
node --import tsx scripts/replay-willie.ts --apply --target testing \
  --env-file /private/testing.env --against-plan /private/willie-plan.json \
  --plan-hash APPROVED_SHA256 --cache-dir /private/willie-cache \
  --report /private/willie-receipt.json
```

L'application relit le contexte et les fichiers, puis refuse toute dérive de
cible, compte de service, affectation, taux, fenêtre ou payload. Les rapports
sont créés en 0600 hors Git, sans écraser un rapport existant. Le reçu est
enregistré `PREPARED` avant l'ingestion puis `ACKNOWLEDGED` après validation de
l'accusé. Un reçu resté `PREPARED` exige une vérification côté API avant de
conclure sur le résultat. Les jours ignorés ne sont pas une preuve d'égalité
avec les anciennes valeurs : contrôler les différences séparément. Un rejeu
avec le même plan conserve les périodes déjà présentes.

### Eveler

Le connecteur `eveler` passe par le pull quotidien existant et le transport
générique `/service-accounts/connectors/ingest`. Son paramétrage d'exploitation
contient `sourcePointId` (identifiant humain fournisseur de l'URL, conservé sous
forme de chaîne), `sourceMeterId` (identifiant interne fournisseur de 24 caractères
hexadécimaux, vérifié contre `data.meter_id`) et `sourceStartDate` (début de collecte ISO avec fuseau, par exemple
`2026-01-01T00:00:00Z`). Les identifiants et secrets restent exclusivement en
environnement. Avant de les renseigner, vérifier le quota fournisseur, la cible
PLE et les données qui chevauchent la fenêtre. Les identifiants PLE existants
sont réutilisés. Aucun appel Eveler n'est fait par le pull si les deux variables
fournisseur ne sont pas renseignées.

Seul le canal `volume` est lu en `m3`, précision 4 et pas de 600 secondes.
Les timestamps décrivent la **fin** des intervalles. Six intervalles distincts
complets donnent un volume horaire avec bornes explicites UTC `[H,H+1h)`.
Un doublon identique ne compte qu'une fois ; les doublons contradictoires,
valeurs négatives ou invalides rendent l'heure concernée incomplète. Les heures
incomplètes sont exclues et comptées dans les métadonnées et journaux agrégés.
Zéro est une valeur valide. Aucun index, canal importé ou volume interpolé
n'est utilisé. La dernière heure encore ouverte attend le passage suivant.

La première collecte commence à la première heure entière à partir de
`sourceStartDate`. Si cette date est dérivée du premier échantillon fournisseur,
tenir compte de sa signification de **fin** d'intervalle (un premier échantillon
à 00:10 peut permettre une heure commençant à 00:00). Les passages suivants
repartent de `mostRecentAvailableDate - 7 jours`, borné par cette date initiale.
Le curseur est celui de l'exploitation : les anciens trous nécessitent un rejeu
ciblé s'ils sortent de cette fenêtre. Les requêtes sont découpées en fenêtres
de 364 jours au plus, plus une marge journalière pour inclure l'échantillon de
fin ; au maximum 30 fenêtres sont acceptées. Les lignes hors fenêtre ne sont
jamais publiées.

Le payload porte `volume`, `m3`, `1 hour` et `SKIP_CONFLICTING_VALUES`.
Un rejeu ajoute les heures absentes et préserve les périodes déjà présentes,
y compris leurs anciennes valeurs si le fournisseur les a corrigées. Il ne
prouve pas que les valeurs ignorées étaient identiques : vérifier séparément
les corrections et les chevauchements avec d'autres sources. L'acquittement
PLE distingue les lots importés des valeurs ignorées. Une erreur fournisseur
ou un acquittement invalide fait échouer le job après traitement des autres
points ; les tentatives BullMQ peuvent le reprendre sans remplacer l'existant.
Les erreurs 429/503 ne déclenchent pas de boucle de requêtes immédiate. Le
jeton fournisseur est réutilisé 55 minutes et renouvelé une seule fois après
un 401. Toutes les requêtes Eveler, y compris l'authentification, sont espacées
d'au moins 1,1 seconde via une porte commune au processus. Cette limite ne
coordonne pas des processus ou environnements distincts. Les appels natifs
préservent proxy/TLS/DNS, refusent les redirections et
expirent après 30 secondes ; les erreurs n'exposent pas les secrets ni les corps.

Le rejeu manuel nécessite **un seul connecteur et un déclarant**, avec bornes
UTC horaires explicites. Le mode par défaut lit PLE et Eveler mais n'ingère rien :

```bash
npm run replay:eveler -- --env-file /private/testing.env \
  --connector CONNECTOR_UUID --declarant DECLARANT_UUID \
  --start 2026-01-01T00:00:00Z --end 2026-02-01T00:00:00Z \
  --cache-dir /private/eveler-cache
```

Ajouter `--apply` pour ingérer sur l'API configurée. Le cache facultatif contient
les réponses de volume brutes privées (répertoire créé en 0700, fichiers en
0600), sans jeton d'authentification ; le conserver hors Git. Il est indexé par
origine, point, fenêtre demandée, canal et précision, indépendamment de la cible
PLE. Réutiliser les **mêmes bornes** avec `--cache-only` pour une vérification ou
une ingestion dans l'autre environnement sans nouveau chargement fournisseur.
Un cache manquant ou invalide arrête le rejeu ; le cache ne se rafraîchit pas
automatiquement. Un répertoire distinct permet une nouvelle lecture volontaire.
En cas d'échec partiel, relancer les mêmes bornes : les lots précédemment
acquittés sont protégés par la politique de conflit. Le résumé affiche les heures
complètes, incomplètes, invalides et ignorées ; un échec rend le code de sortie 1.

## Architecture (fichiers)

- `index.ts` — importe et démarre `src/server.ts`
- `src/server.ts` — Express, routes, graceful shutdown (workers, queues, Redis, Sentry)
- `src/instrument.ts` — initialisation Sentry
- `src/queues/config.ts` — définition des jobs et files BullMQ
- `src/queues/redis.ts` — connexion Redis
- `src/queues/jobs.ts` — `addJobPullUpdatedData`, `addJobProcessDeclaration`
- `src/queues/scheduler.ts` — planification cron BullMQ
- `src/queues/workers.ts` — workers `pull-updated-data` / `process-declaration`
- `src/jobs/pull_updated_data.ts` — orchestration du pull
- `src/jobs/process-declaration.ts` — traitement d’une déclaration uploadée
- `src/connectors/` — `base-connector.ts`, `types.ts`, implémentations enregistrées dans `index.ts`
- `src/services/partageonsleau-client.ts` — client PLE (mock ou API)
- `src/services/mock_responses.ts` — données locales lorsque l’API PLE n’est pas configurée

### Connecteurs enregistrés

Le [registre](src/connectors/index.ts) comprend :

- API : `willie`, `orange_live_objects`, `omniscient_murgat`, `eveler`.
- Fichiers : `aquasys`, `bv_tech`, `template_file`, `smnpr`, `gidaf`.

## Contrat de sortie connecteur

Chaque connecteur produit un payload standardisé par point, défini dans
[`src/connectors/types.ts`](src/connectors/types.ts) :

- `id_point_de_prelevement`
- `flow_type` éventuel (`PRELEVEMENT` ou `REJET`), `source_type` et métadonnées de source
- `metrics[]` avec :
  - `type` (`index`, `volume` ou `debit`)
  - `granularity`, `conflictPolicy` et `usage` éventuel
  - `values[]` (`date`, `value`, éventuellement `periodStart` et `periodEnd` pour une période semi-ouverte)
  - `unit` (`m3`, `L/s` ou non renseignée)

## Willie (comportement actuel)

Le connecteur Willie appelle :

- `GET https://api.meetwillie.com/v1/stations/consumption`

Paramètres typiques :

- `stationIds` = `sourcePointId` (identifiant station Willie)
- `startDate` = `mostRecentAvailableDate` renvoyée par l'API, ou date d'activation définie dans le connecteur si aucune donnée n'est disponible
- `endDate` = maintenant
- `resolution` = `day`

La réponse `stations[].datapoints[]` est mappée vers le format commun.

## Fichiers de La Réunion

### Contrôle avant dépôt

L’API appelle le contrôle signé avec le format `reunion_multi_param` ou
`reunion_camion_citerne` et le même secret que pour les dépôts. Elle vérifie
l’extension et l’antivirus. L’orchestrateur accepte au maximum 50 000 000 octets
par fichier, vérifie le classeur dans un thread isolé et renvoie le rapport
`{version, errors}`. Chaque diagnostic comporte un code, une gravité
(`error` ou `warning`), un message et les références disponibles de la feuille
et de la cellule. Le rapport contient toutes les anomalies, sans données brutes.
Aucune tâche de traitement n’est créée par ce contrôle.

Une erreur dans le rapport bloque le dépôt. Un avertissement accompagne la
déclaration. En cas d’indisponibilité, le client doit refaire le contrôle avant
d’autoriser le dépôt. Le service traite deux contrôles simultanés par instance
avec une limite de 150 secondes chacun. Un dépassement renvoie HTTP 503.

Deux séries d’un même paramètre doivent différer par le détail du suivi ou
la profondeur. Le contrôle de cohérence entre débit et volume prélevés
concerne les mêmes suivis sur des périodes complètes identiques. Une date
répétée dans un classeur camion-citerne bloque le dépôt, y compris si les
points concernés sont différents.

Sur les nouveaux dépôts, un classeur multiparamètre doit contenir au moins
une mesure exploitable. Les onglets ignorés et les colonnes écartées pour
fréquence « autre » ne réservent aucun paramètre. Un onglet de fréquence
inconnue doit être renommé. À partir de deux lignes, si une colonne déclarée
est entièrement vide, chaque ligne sans remarque est signalée. Le signe
moins typographique est conservé comme un signe négatif et les bornes du
paramètre s’appliquent. Un volume camion-citerne hors des colonnes du modèle
doit également porter un en-tête de point valide.

### Recette locale

Pour la recette locale, préparer les configurations et le compte de service
avec `scripts/reunion/prepare-local.js` dans le dépôt API, puis lancer depuis
la racine de cet orchestrateur :

```sh
reunion_runtime="$HOME/.local/share/preservonsleau/imports/reunion-local-20261025/runtime"
npm run build
BIND_HOST=127.0.0.1 SCHEDULER_ENABLED=false WORKER_JOBS=process-declaration \
  node --env-file="$reunion_runtime/orchestration-local.env" dist/index.js
```

Le serveur écoute sur le port 5501 et appelle l'API locale sur le port 5500.
Seuls les dépôts de déclaration sont traités ; les collectes planifiées sont
désactivées. Le parcours existant de PE est conservé. L'API ouvre les deux formats
aux 244 préleveurs avec `enable-local-formats.js`, indépendamment de la sélection
des dossiers historiques. Cette recette ne signifie pas que l'ancienne
instance est décommissionnée ni que les environnements distants sont déployés.

Les connecteurs `reunion_camion_citerne` et `reunion_multi_param` lisent XLS,
XLSX et ODS. Le premier accepte les types `camion-citerne` et
`reunion-camion-citerne`, le second `aep-zre`, `icpe-hors-zre` et
`reunion-multi-param`. Les noms du registre sont également acceptés.

Leur sortie native est distincte des métriques numériques des autres
connecteurs : `data.nativeTemporal=true`, `data.series[].nativeTemporal=true`,
valeurs décimales en chaînes, quinze paramètres et unités natifs, remarques et
cellules d'origine. Les dates locales sont interprétées dans `Indian/Reunion`
puis transmises en UTC. Une observation instantanée a des bornes égales ; un
volume conserve sa période, sans étalement en jours ni calcul d'index dérivé.
Le format camion accepte aussi les périodes explicites `01/12/2025 au 19/12/2025` :
un seul cumul, de minuit local le premier jour à minuit après le dernier jour,
avec une fréquence `irregular`. Les zéros et le texte original sont conservés ;
une période inversée est signalée. Les lignes sans date du modèle camion
sont ignorées.
Le parseur conserve la première mesure en cas de doublon et signale
chaque cellule écartée. Le modèle multiparamètre contrôle le jour local
pour les fréquences journalières ou supérieures, la minute pour les fréquences
horaires, au quart d’heure et à la minute, et l’instant exact pour les mesures
à la seconde.
L'API associe les points par `reunion:DEP-974:point:<code>` et applique
les règles habituelles de publication. L'identifiant de série est stable pour
une pièce, un onglet et une colonne.

Le worker analyse un fichier à la fois et prépare les parties JSON dans son
répertoire temporaire privé. Il vise 16 MiB par partie, en conservant chaque
série entière ; une série plus volumineuse peut occuper une partie dédiée
jusqu'à 48 MiB, enveloppe comprise. Au-delà, le traitement échoue explicitement
avant tout envoi et les originaux restent conservés. Les erreurs sont gardées
intégralement. Une fois le nombre de parties connu, elles sont envoyées dans
l'ordre avec `data.batch={id,index,total}` (index à partir de zéro). Le hash
inclut le contenu de toutes les parties et reste stable au rejeu. Fichiers et
parties temporaires sont supprimés, y compris en cas d'échec.

Pour analyser un fichier local sans réseau ni démarrage des workers :

```sh
node --import tsx scripts/parse-reunion.ts \
  --file /chemin/prive/suivi.xlsx --type aep-zre --file-id piece-stable \
  --output /chemin/prive/analyse.json
```

Le JSON de sortie est privé (mode `0600`) et ne doit pas être versionné.
Après compilation, l'import historique peut appeler directement
`parseReunionFile({buffer, filename, fileId, typeCode, historical: true})` depuis
`dist/src/connectors/reunion.js`. Le résultat contient `{series, errors}`.
`getReunionDiagnostics(result)` fournit le même type de rapport que le contrôle
avant dépôt. La reprise DN garde les mesures lisibles hors limites avec leur
signe, unité et instant d’origine. Ce mode est réservé à la reprise hors ligne.
