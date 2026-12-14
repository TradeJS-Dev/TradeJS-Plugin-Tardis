# Повтор исполнения по данным Tardis для TradeJS

[English](README.md)

Оцените стоимость рыночной заявки на бессрочном USDT-контракте Bybit в прошлом. Плагин восстанавливает видимые уровни стакана из `incremental_book_L2` и отдельно читает сделки `trades`. Оба набора доступны только для диагностики исполнения. TradeJS отклоняет их в `dataInputs` стратегии.

## Установка из исходников

Соберите пакет с Node.js 24 и Yarn 4. Для запуска нужны PostgreSQL и сборка [TradeJS](https://github.com/TradeJS-Dev/TradeJS) с поддержкой ADR 0013 и `data:replay`. В версии 3.1.30 этой команды ещё нет.

```sh
corepack enable
yarn install --immutable
yarn checks
yarn pack -o tradejs-plugin-tardis-0.1.0.tgz
```

В тестовом Project выполните `yarn add file:../tradejs-plugin-tardis/tradejs-plugin-tardis-0.1.0.tgz`. Добавьте `'@tradejs/plugin-tardis'` в `dataProviders` файла `tradejs.config.ts`. Задайте в `dataProviderScope` постоянное имя, уникальное для проекта и лицензии. Ограничьте доступ к `data/providers` и сохраняйте резервную копию вместе с базой PostgreSQL.

## Подготовьте загрузку

Выберите для каждого задания один завершившийся день UTC, один инструмент и один поток. Проверьте [доступность данных Bybit](https://docs.tardis.dev/historical-data-details/bybit) и [исторические параметры контракта](https://docs.tardis.dev/api/instruments-metadata-api) на весь день. Сборщик проверяет переданные параметры и сверяет с ними каждую строку. Достоверность источника этих параметров проверяет владелец проекта.

Сохраните **условный пример** в `terms.json`. Замените данные контракта, включая дату листинга, проверенными значениями. Время укажите в миллисекундах UTC, в `evidence` запишите идентификатор подтверждения без секретов. Установите `storageAllowed` в `true` только при наличии права на хранение.

```json
{
  "market": "bybit-linear-perpetual",
  "symbol": "ETHUSDT",
  "amountUnit": "base",
  "listedAt": 1703980800000,
  "validFrom": 1704067200000,
  "validTo": 1704153600000,
  "priceStep": 0.01,
  "amountStep": 0.01,
  "evidence": "fixture-v1",
  "storageAllowed": false,
  "maxBytes": 536870912
}
```

- `maxBytes` ограничивает общий размер сжатого файла, блоков повтора и индекса для одного задания. Перед загрузкой TradeJS проверяет свободное место. Для нескольких заданий `planCollection({files, previousBook, storageAllowed, maxBytes, maxRequests, availableBytes})` проверяет общий бюджет. Для каждого файла укажите `contract` (поля инструмента до `evidence` включительно), `day`, `stream` (`bookL2` либо `trades`) и `maxBytes`. В `previousBook` можно добавить стакан предыдущего дня.
- Для отдельного файла можно задать контрольную сумму `expectedSha256` и `gapsUs` — моменты подтверждённых пропусков в микросекундах от начала эпохи, по возрастанию через запятую.
- [API выгрузок](https://docs.tardis.dev/downloadable-csv-files/api) предоставляет образцы за первое число месяца. Для остальных дат передайте `TRADEJS_DATA_TARDIS_API_KEY` в окружение сборщика. Учитывайте два запроса на файл с учётом перенаправления в хранилище. Загрузка расходует квоту.

## Загрузите файлы и проверьте покрытие

Запустите из Project последовательную загрузку и проверьте оба отчёта до повтора.

```sh
from=1704067200000
to=$((from+86400000))
params=$(cat terms.json)
for stream in bookL2 trades; do
  yarn exec tradejs data:backfill --dataset "tardis.$stream" --subjects ETHUSDT --from "$from" --to "$to" --maxRequests 2 --params "$params" || break
done
yarn exec tradejs data:coverage --dataset tardis.bookL2 --subjects ETHUSDT --from "$from" --to "$to"
```

Поле `gaps` у инструмента показывает дни без файлов. В `partitions[].gaps` перечислены разрывы внутри каждого файла в микросекундах. Размер объектов указан в `objectBytes`. Для повтора возьмите `snapshot` из последнего отчёта. Исправленная выгрузка создаёт новую ревизию. При обрыве файла прежний снимок остаётся доступен.

## Сравните исполнение тех же заявок

Сохраните в `execution.json` полученный `snapshot` целиком, время и задержки для каждой заявки, цену сигнала, цену исходной модели и комиссию в базисных пунктах. Поля с окончанием `Us` задаются целым числом микросекунд. Чтобы использовать загруженный стакан предыдущего дня до первого снимка текущих суток, укажите `previousDay: true`.

```json
{
  "snapshot": { "scope": "...", "sequence": 2, "hash": "..." },
  "symbol": "ETHUSDT",
  "previousDay": false,
  "orders": [
    {
      "id": "example-1",
      "signalUs": 1704110400000000,
      "sendDelayUs": 10000,
      "networkDelayUs": 30000,
      "feedDelayUs": 5000,
      "side": "buy",
      "quantity": 3,
      "feeBps": 5.5,
      "signalPrice": 2300,
      "baselinePrice": 2301
    }
  ]
}
```

```sh
yarn exec tradejs data:replay --dataset tardis.bookL2 --spec execution.json
```

Для расчёта доступны данные по момент `signalUs + sendDelayUs + networkDelayUs - feedDelayUs` включительно. При покупке модель идёт по предложениям продажи от минимальной цены, при продаже — по заявкам на покупку от максимальной. Две единицы по 100 и одна по 103 дают среднюю цену 101. При запросе четырёх цена последней единицы останется неизвестной.

В `costs` отдельно видны изменение цены до отправки, движение за время доставки, затраты на прохождение уровней и разница с исходной моделью. Обе оценки используют одинаковую ставку комиссии на исполненный объём. Положительные издержки означают ухудшение. В `total` уже входит комиссия `fee`.

Проверьте `status` (`filled`, `partial` или `unavailable`), остаток `remainder` и признак неоднозначного порядка `activity.orderUncertain`. После неполного снимка, пересечения сторон или подтверждённого пропуска расчёт возобновляется с полного снимка. По [формату CSV](https://docs.tardis.dev/downloadable-csv-files/data-types) нельзя подтвердить непрерывность биржевых сообщений. Модель не подтверждает реальную сделку, скрытый объём и место в очереди. Для сравнения с чтением от начала файла включите `sequential: true`.

## Интеграционная проверка

Запускайте из Project с подключением к тестовой базе PostgreSQL в `.env`. Тест использует временные таблицы, искусственные файлы и собранную команду TradeJS.

```sh
export TRADEJS_FRAMEWORK_REPOSITORY_ROOT=/path/to/TradeJS
node --env-file=.env --test ../tradejs-plugin-tardis/test/archive.integration.mjs
```

[Лицензия MIT](LICENSE)
