# Protocole de benchmark

Objectif : comparer ce service à un worker Java réglé, à conditions égales.

## Conditions communes
- Même machine, broker et base sur une autre machine que le worker.
- 1 worker, limité à 2 CPU ; topic de 6 partitions.
- Même schéma, même validation JSON, mêmes lots (500 messages, 100 ms), même idempotence.
- Tables vidées et nouveau groupe de consommateurs à chaque essai.

## Référence Java (à écrire)
Spring Kafka en écoute par lots, insertion JDBC groupée avec reWriteBatchedInserts=true,
offsets validés après le commit SQL, GC et mémoire réglés et notés.

## Charge
    loadgen <brokers> events 5000000 512
Refaire avec 4096 octets.

## Mesures (3 essais, garder la médiane)
| Mesure | Rust | Java |
| --- | --- | --- |
| Messages par seconde, topic prérempli | | |
| Mémoire maximale (RSS) | | |
| Secondes CPU par million de messages | | |
| Latence p99 de production à insertion, à 50 % du débit maximal | | |

## Validité
Un essai compte seulement si events + rejected_events égale le nombre produit.
