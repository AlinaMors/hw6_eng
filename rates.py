"""Курсы ЦБ на дату публикации. Кэш сохраняет воспроизводимость."""
import csv
import math
from bisect import bisect_right
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
from xml.etree import ElementTree as ET

CODES = {'USD': 'R01235', 'EUR': 'R01239', 'UZS': 'R01717'}


def load_rates(keys, cache):
    cache = Path(cache)
    rates = {}
    if cache.exists():
        with cache.open(encoding='utf-8', newline='') as f:
            for row in csv.DictReader(f):
                key = (row['currency'], date.fromisoformat(row['published_at']))
                rate = float(row['rate'])
                if not math.isfinite(rate) or rate <= 0:
                    raise ValueError(f'Некорректный сохранённый курс {key}: {rate}')
                if key in rates and rates[key] != rate:
                    raise ValueError(f'В кэше разные курсы для {key}')
                rates[key] = rate
    requested = set(keys)
    for currency in sorted({c for c,d in requested}):
        missing = sorted(d for c,d in requested if c == currency and (c,d) not in rates)
        if not missing:
            continue
        if currency not in CODES:
            raise ValueError(f'Нет идентификатора ЦБ для {currency}')
        params = dict(date_req1=(missing[0]-timedelta(days=14)).strftime('%d/%m/%Y'),
                      date_req2=missing[-1].strftime('%d/%m/%Y'), VAL_NM_RQ=CODES[currency])
        url = 'https://www.cbr.ru/scripts/XML_dynamic.asp?' + urlencode(params)
        with urlopen(url, timeout=60) as response:
            root = ET.fromstring(response.read())
        series = sorted((datetime.strptime(r.attrib['Date'], '%d.%m.%Y').date(),
                         float(r.findtext('Value').replace(',', '.')) / int(r.findtext('Nominal'))) for r in root.findall('Record'))
        if any(not math.isfinite(value) or value <= 0 for _, value in series):
            raise ValueError(f'Банк России вернул некорректный курс {currency}')
        days = [d for d,v in series]
        for day in missing:
            i = bisect_right(days, day)-1
            if i < 0 or series[i][1] <= 0:
                raise ValueError(f'Нет курса {currency} на {day}')
            rates[currency,day] = series[i][1]
    cache.parent.mkdir(parents=True, exist_ok=True)
    with cache.open('w', encoding='utf-8', newline='') as f:
        w = csv.writer(f); w.writerow(['currency','published_at','rate'])
        w.writerows((c,d.isoformat(),v) for (c,d),v in sorted(rates.items()))
    return [(c,d,rates[c,d]) for c,d in sorted(requested)]
