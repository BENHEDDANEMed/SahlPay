# Partie 4 — Structured Streaming depuis Kafka

Code : `notebooks/partie4_streaming.ipynb` (Bronze) et `streaming/partie4_console.py` (console). Producer : 20 événements/s.

## 1. Source → transformation → sink

Spark voit le topic comme une **table infinie** : chaque nouveau message est une nouvelle ligne.
La **source** lit Kafka (`readStream`), la **transformation** décode le JSON avec `from_json` et le schéma de la Partie 3, le **sink** écrit le résultat (console, ou fichiers JSON dans `lake/bronze/transactions_raw/` avec un checkpoint dédié).

## 2. Micro-batch et traitement continu

| | Micro-batch `trigger(processingTime="10 seconds")` | Continu `trigger(continuous="1 second")` |
|---|---|---|
| Principe | un petit job toutes les 10 s sur les messages arrivés | des tasks permanentes lisent message par message |
| Latence | secondes | millisecondes |
| Garantie | exactly-once possible | at-least-once |
| Limites | — | expérimental ; pas d'agrégation |

Nous utilisons le micro-batch, car il faut des agrégations.

## 3. Les trois modes de sortie

| Mode | Affiche à chaque micro-batch | Notre usage |
|---|---|---|
| `append` | seulement les nouvelles lignes | flux brut |
| `complete` | tout le résultat | nombre par ville et statut |
| `update` | les lignes modifiées | fenêtres de 5 min avec watermark |

## 4. Watermark et événement en retard

`withWatermark("event_time", "10 minutes")` : watermark = plus grand `event_time` vu − 10 min. Une fenêtre dont la fin est avant le watermark est fermée.

**Exemple de nos logs.** `TX-79692855 COMPLETED` : `event_time` 19:54:56, arrivé à 20:09:25, soit **869 s** (environ 15 min) de retard. Le watermark valait alors environ 19:59:24 et la fenêtre de l'événement finissait à 19:55:00 : d'après ce calcul il **serait ignoré** par le comptage. Il reste présent dans Bronze. Dans un autre lancement, le mode `watermark` a écarté 27 lignes (`numRowsDroppedByWatermark`, qui compte des lignes après agrégation partielle).

Le watermark compare la **fin de la fenêtre** : un retard d'un peu plus de 10 min peut encore être accepté. En mode `complete`, rien n'est supprimé.

## 5. Résultats

- Console : 15 (`append`), 13 (`complete`) et 13 (`update`) micro-batches en 180 s.
- Bronze : 47 152 messages, répartis sur les 3 partitions (15 835 / 15 601 / 15 716).
- Retards mesurés : 46 068 à l'heure, 968 entre 30 s et 10 min, 116 au-delà ; maximum 869 s.
- Réglage : `spark.sql.shuffle.partitions = 4`. Avec 200 (défaut), le premier micro-batch ne finissait pas en 90 s sur nos 4 cœurs.
