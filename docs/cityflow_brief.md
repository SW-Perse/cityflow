# Projet 3 — CityFlow

**Supervision temps réel des parkings et de la mobilité urbaine**

*WORD 3 | Mastère 2 Data Engineer | CityFlow — Projet fil rouge, dossier étudiant*

> Transcription en markdown du sujet papier (9 pages photographiées). Le contenu est repris tel quel ; seule la mise en forme a été adaptée. Le schéma d'architecture (page 4) est redessiné en Mermaid.

**CLIENT / COMMANDITAIRE** : Agglomération — réseau de parkings connectés

`Smart City` `Streaming + batch` `Data Quality` `Dashboard` `40–45 h / étudiant`

**Équipe : 4 étudiants • Charge cible : 40–45 h par étudiant • Soutenance finale : 30 min**

*Objectif : livrer un produit data démontrable, exploitable, observable et documenté — pas seulement un notebook ou un dashboard statique.*

---

## 1. Votre mission

> **SITUATION CLIENT**
> Une agglomération exploite plusieurs parkings connectés. Les capteurs remontent entrées, sorties, places disponibles et état d'équipements. La donnée est irrégulière : capteurs bloqués, compteurs incohérents, décalage entre événements et occupation affichée. La ville veut superviser la saturation, informer les opérateurs et comprendre les anomalies historiques.

**Construire une plateforme CityFlow qui consolide les flux de parkings, enrichit les données avec météo/événements, détecte les incohérences et fournit une interface de supervision temps réel et historique.**

### Résultat attendu

- **Vue ville** : occupation, saturation, fraîcheur et état des parkings en un écran.
- **Historique** : analyser entrées/sorties et périodes de saturation.
- **Qualité** : détecter compteurs impossibles, capteurs muets et incohérences entre flux et capacité.
- **Alerting** : signaler une saturation durable ou une rupture de collecte.
- **Industrialisation** : pipeline reproductible, testé, observable et documenté.

---

## 2. Périmètre fonctionnel

### Utilisateurs cibles

- **Centre de supervision** : voir l'état global et traiter les alertes.
- **Responsable parking** : analyser occupation, entrées/sorties et anomalies.
- **Responsable mobilité** : comparer zones et périodes, préparer les plans de circulation.
- **Équipe data/ops** : surveiller qualité, retard et fonctionnement du pipeline.

### Fonctions obligatoires

- Ingestion des événements d'occupation/entrée/sortie en continu.
- Chargement ou appel planifié de météo, calendrier d'événements et référentiels.
- Calcul d'occupation courante et historique avec contrôle de cohérence.
- Détection de saturation durable, capteur silencieux et compteur impossible.
- API ou couche de service pour l'interface.
- Dashboard ville + vue parking + historique + anomalies.
- Traitements batch pour consolidation quotidienne et réconciliation.
- Observabilité technique et fraîcheur des données.

### Hors périmètre

- Pas de pilotage réel de barrières de parking.
- Pas de paiement ou tarification transactionnelle complète.
- Pas de modèle ML obligatoire ; une analyse descriptive robuste suffit.

---

## 3. Données et contrats

### Sources de données

| Source | Format / fréquence | Rôle |
|---|---|---|
| Événements parking | JSON — continu | Entrée, sortie, snapshot d'occupation, statut capteur. |
| Référentiel parkings | CSV / PostgreSQL | Capacité, coordonnées, zone, nombre de bornes. |
| Météo | API simulée / CSV | Pluie, température, conditions. |
| Événements ville | CSV / API simulée | Concert, match, salon, horaire et zone. |

### Événement principal — exemple de contrat

```json
{
  "event_id": "pk_2a1...",
  "event_time": "2026-11-19T17:42:10Z",
  "parking_id": "PERRACHE_01",
  "event_type": "ENTRY",
  "vehicle_delta": 1,
  "reported_occupancy": 731,
  "sensor_id": "GATE_A_02"
}
```

### Règles de qualité minimales

- `event_id` unique ou mécanisme équivalent de déduplication.
- Occupation comprise entre 0 et capacité, sauf état explicitement "inconnu".
- Les entrées/sorties doivent être compatibles avec le calcul d'occupation ou produire une anomalie.
- Les snapshots contradictoires doivent être historisés et traités selon une règle documentée.
- Un capteur silencieux doit être distingué d'un parking réellement vide ou plein.
- Les données météo/événements doivent porter une fraîcheur et une période de validité.

> **IMPORTANT**
> Une ligne ou un événement invalide ne doit pas faire tomber tout le pipeline. Vous devez choisir et documenter une stratégie : rejet, quarantaine/DLQ, correction, réconciliation ou autre mécanisme justifié.

---

## 4. Architecture cible de référence

**Flux de référence — CityFlow**

```mermaid
flowchart LR
    S[Capteurs parkings] -- occupation --> K[Kafka]
    K --> V[Validation / Cohérence]
    M[API météo / événements] -- API --> A[Airflow]
    R[Référentiel parkings] -- batch --> A
    A -- enrich. --> V
    A -- référentiel --> P[(PostgreSQL)]
    V -- historique --> C[(ClickHouse)]
    C --> API[API / alerting]
    P --> API
    API --> D[CityFlow Dashboard]
```

*Architecture indicative. Vous pouvez proposer une autre architecture si vous justifiez précisément vos choix et leurs compromis.*

- Kafka ou équivalent gère le flux des capteurs ; Airflow ou équivalent les enrichissements et consolidations planifiées.
- PostgreSQL peut porter référentiels et états ; ClickHouse ou équivalent convient à l'historique analytique.
- L'interface doit pouvoir distinguer "0 place" de "donnée inconnue / capteur en panne".
- Les enrichissements météo/événements sont utilisés pour contextualiser, pas pour masquer les erreurs de collecte.

### Contraintes non négociables

- Jamais d'occupation négative ou supérieure à la capacité sans alerte explicite.
- Le système doit conserver l'historique permettant d'expliquer une valeur actuelle.
- Une perte temporaire de flux doit être détectée et visible dans l'interface.
- Les consolidations quotidiennes doivent être relançables sans double comptage.
- La plateforme doit être reproductible sur environnement de développement.

---

## 5. Interface produit obligatoire

> **PRINCIPE**
> Votre interface n'est pas décorative. Elle doit répondre à des décisions métier concrètes et être alimentée par les données réellement produites par votre pipeline.

| Écran / vue | Contenu minimum | Question métier à laquelle il répond |
|---|---|---|
| Vue Ville | Parkings, taux d'occupation, statut, fraîcheur, alertes. | Où la ville est-elle proche de la saturation ? |
| Vue Parking | Occupation, entrées/sorties, capacité, incidents, historique court. | Que se passe-t-il dans ce parking ? |
| Historique | Courbes d'occupation, heures de pointe, périodes saturées. | Quand et combien de temps la saturation se produit-elle ? |
| Contexte | Météo, événements proches, comparaison avec jours similaires. | Quels facteurs peuvent expliquer le pic ? |
| Qualité / technique | Silence capteur, incohérences, retard, rejets, lag. | La valeur affichée est-elle fiable ? |

### Critères UX minimum

- L'utilisateur comprend en moins de 30 secondes l'état global de la situation.
- Les alertes et anomalies sont visibles et interprétables, pas seulement affichées sous forme de logs.
- Un indicateur peut être exploré jusqu'à un niveau de détail utile (drill-down ou vue dédiée).
- Les données affichées portent un horodatage ou un indicateur de fraîcheur.
- Les cas "aucune donnée", "donnée en retard" et "erreur" sont gérés explicitement.

---

## 6. Scénarios difficiles à supporter

| Scénario | Attendu |
|---|---|
| Snapshot = 0 alors que 740 véhicules étaient présents 30 s avant. | Anomalie détectée ; aucune interprétation silencieuse comme parking vide. |
| Entrées > capacité théorique. | Contrôle de cohérence et traitement explicite. |
| Capteur d'une barrière muet 25 min. | Fraîcheur dégradée, alerte, état "incertain" si nécessaire. |
| Événements dupliqués après reconnexion. | Pas de double comptage. |
| Consolidation rejouée pour une journée. | Résultats stables et reproductibles. |
| Concert à proximité + pluie + pic soudain. | Contexte visible sans conclure automatiquement à une causalité. |

> **ATTENTION**
> D'autres changements de besoin ou incidents pourront être communiqués pendant le projet. Votre architecture doit rester modifiable et votre équipe doit conserver du temps pour l'adaptation.

---

## 7. Organisation de l'équipe — 4 personnes

> **RÈGLE D'ÉQUIPE**
> Le projet doit exiger le travail des quatre membres. Il est interdit de découper définitivement "une personne = un outil". Les responsabilités tournent entre les phases et chaque étudiant doit comprendre l'ensemble du système.

| Responsabilité | Ce qu'elle implique |
|---|---|
| Architecture / data contracts | Modèle de flux, contrats, schémas, décisions et risques. |
| Pipeline / orchestration | Ingestion, traitements, retries, replay, scheduling, dépendances. |
| Storage / API / produit | Modèle de données, requêtes, API et intégration avec l'interface. |
| Quality / observability / delivery | Tests de données, métriques, alertes, CI/CD, runbook et exploitation. |

### Charge et phases

| Phase | Charge cible / étudiant | Résultat attendu |
|---|---|---|
| Phase 1 — Cadrage & architecture | 6 h | Comprendre le besoin, définir les contrats de données, choisir l'architecture, définir le MVP et les risques. |
| Phase 2 — Pipeline & stockage | 14 h | Ingestion, validation, persistance, transformations, reprise/replay et données de test. |
| Phase 3 — Produit & exploitation | 12 h | API, interface, observabilité, alertes, qualité, scénarios d'incident. |
| Phase 4 — Industrialisation & soutenance | 10–13 h | Tests, CI/CD, documentation, runbook, répétition démo, soutenance et corrections finales. |

---

## 8. Livrables obligatoires

| Livrable | Contenu attendu |
|---|---|
| Produit fonctionnel | Pipeline + dashboard CityFlow de bout en bout. |
| Dépôt Git | Code, configuration, tests, CI/CD et README. |
| Architecture | Flux streaming/batch, modèles, contrats et décisions. |
| Simulateur | Parkings, événements, anomalies et paramètres reproductibles. |
| Qualité & observabilité | Règles, métriques, alertes et dashboard technique. |
| Analytique | Historique, agrégations, périodes de saturation et comparaisons. |
| Runbook | Procédures pour silence capteur, incohérence, lag et replay. |

---

## 9. Tests, observabilité et exploitation

### Tests minimum

- Test capacité : occupation < 0 ou > capacité.
- Test déduplication après reconnexion.
- Test silence capteur et fraîcheur.
- Test de replay d'une journée consolidée.
- Test de cohérence entre delta d'événement et snapshot d'occupation.
- Test d'intégration jusqu'à l'interface.

### Observabilité minimum

- Événements/seconde par parking.
- Âge du dernier événement et statut de fraîcheur.
- Nombre d'anomalies de cohérence / doublons / rejets.
- Lag du traitement streaming.
- Durée et statut des consolidations Airflow ou équivalent.
- Alertes saturation durable et silence capteur.

### Runbook

- **Symptôme observable** : comment reconnaître le problème ?
- **Diagnostic** : quelles vérifications faire, dans quel ordre ?
- **Action** : quelle correction ou mitigation appliquer ?
- **Vérification** : comment confirmer que le système est revenu à la normale ?
- **Prévention** : que modifier pour éviter une répétition ?

---

## 10. Soutenance finale — 30 minutes

| Séquence | Durée | Attendu |
|---|---|---|
| Contexte & besoin client | 4 min | Reformuler le problème, les utilisateurs et les décisions métier. |
| Architecture & choix | 6 min | Expliquer le flux de bout en bout et deux compromis techniques importants. |
| Démonstration live | 10 min | Montrer ingestion, traitement, interface et au moins un cas dégradé. |
| Diagnostic imposé | 5 min | Réagir à une panne ou anomalie annoncée par le jury. |
| Questions individuelles | 5 min | Le jury interroge librement les quatre membres. |

---

## 11. Barème sur 100

| Critère | Points | Ce qui est évalué |
|---|---|---|
| Architecture & justification | 15 | Choix cohérents, limites explicitées, capacité à défendre les compromis. |
| Pipeline / orchestration | 15 | Ingestion, traitements, reprise, scheduling, robustesse. |
| Qualité / idempotence / erreurs | 15 | Doublons, retard, données invalides, DLQ/quarantaine, replay. |
| Stockage & modèle | 10 | Schémas adaptés aux usages, indexation/partitionnement, justification. |
| API & interface produit | 10 | Interface réellement utilisable, parcours métier clair, données fiables. |
| Observabilité & exploitation | 10 | Métriques, logs, alertes, dashboard technique, runbook. |
| Tests & CI/CD | 10 | Tests automatisés pertinents, pipeline de validation/déploiement. |
| Documentation | 5 | README, architecture, procédures, limites, décisions. |
| Soutenance & maîtrise collective | 10 | Démo, argumentation, réponses de chacun, capacité de diagnostic. |

> **RÈGLE INDIVIDUELLE**
> La note d'équipe peut être modulée individuellement. Chaque membre doit être capable d'expliquer le pipeline de bout en bout. Le jury peut choisir aléatoirement la personne qui répond à une question ou réalise une manipulation.

---

## 12. Checklist avant remise

- Dépôt Git propre : historique lisible, branches/PR ou stratégie équivalente, aucun secret commité.
- README "démarrage en moins de 15 minutes" avec prérequis et commandes.
- Schéma d'architecture et flux de données à jour.
- Jeu de données / simulateur reproductible et documenté.
- Pipeline fonctionnel sur un scénario nominal et au moins trois scénarios dégradés.
- Interface de démonstration avec données réellement issues du pipeline.
- Observabilité : métriques, logs structurés et au moins deux alertes exploitables.
- Tests automatisés + preuve d'exécution dans la CI/CD.
- Runbook d'exploitation : symptômes, diagnostic, actions, vérification du retour à la normale.
- Présentation finale et démo préparées ; aucune vidéo préenregistrée ne remplace la démonstration live.

> **CRITÈRE DE RÉUSSITE**
> Le jury doit pouvoir injecter un compteur impossible ou couper un capteur : CityFlow doit signaler l'incertitude, éviter une fausse information métier et permettre à l'équipe de diagnostiquer puis corriger.
