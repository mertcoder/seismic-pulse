"""Kursun referans producer'larını (waveform_producer, catalog_producer) başka bir topic'e bastırır.

Mesaj biçimi, anahtarlar, Kafka timestamp'leri, heartbeat'ler ve adımlama birebir kursun kodu (spec §3.2: "use or port
them, but keep it"); yalnız topic adı değişir ve replay_log satırına "topic" eklenir (infra/run-job.sh koşunun okuduğu
topic'in replay_offset_ms'ini bu alanla bulur).

Neden (spec §3.3 replay set): kaynak topic'ler (seis.waveform.chunks, seis.catalog.feed) kanonik 14 günlük replay için
bir kez basılıp proje boyunca saklanır. Kısa denemeler, --speed 1 gecikme pencereleri ve jitter deneyleri kendi
topic'lerine basılır; kanonik topic'e ikinci kez basmak bounded/reconciliation koşularına tekrar mesaj sokardı.

    python py/produce.py waveform --topic seis.waveform.rt1 --stations dev --start ... --end ... --speed 1 --wall-zero W
    python py/produce.py catalog  --topic seis.catalog.rt1  --start 2019-06-04T00:00:00Z --end ... \\
        --align-at ... --pace-until ... --speed 1 --wall-zero W
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1", "producers"))


def main():
    if len(sys.argv) < 4 or sys.argv[1] not in ("waveform", "catalog") or sys.argv[2] != "--topic":
        raise SystemExit("kullanım: produce.py waveform|catalog --topic TOPIC [producer argümanları]")
    kind, topic = sys.argv[1], sys.argv[3]
    if topic in ("seis.waveform.chunks", "seis.catalog.feed") and os.environ.get("CANONICAL") != "1":
        raise SystemExit(f"{topic} kanonik kaynak topic'i: kursun producer'ını doğrudan kullanın (ya da CANONICAL=1)")
    mod = __import__(f"{kind}_producer")
    mod.TOPIC = topic
    orig = mod.log_once

    def log_once(a, row):
        orig(a, dict(row, topic=topic))

    mod.log_once = log_once
    sys.argv = [f"{kind}_producer.py"] + sys.argv[4:]
    mod.main()


if __name__ == "__main__":
    main()
