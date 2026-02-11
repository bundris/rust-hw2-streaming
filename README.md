# Домашнее задание 2 - стриминг котировок
Структура проекта - workspace с 3 crate:
- quote-server - сервер, слушает заданный tcp, парсит входящие команды и рассылает клиентам котировки по udp
- quote-client - клиент, отправляет серверу tcp запрос с командой STREAM и читает поток котировок по udp
- quote-common - общий struct котировок как они выглядят и их сериалайзер

## Данные
Так как реальных котировок у нас нет, генерируются случайные значения в quote-server. Список тикеров берется из `data/tickers.txt`.
Список запрашиваемых тикеров первым клиентом - `data/tickers_sub1.txt`, вторым - `data/tickers_sub2.txt`.
В списке для клиента 2 есть фейковый тикер (имитация опечатки/некорректных данных). 

## Запуск
### quote-server
Пример команды
```shell
./target/debug/quote-server --tickers data/tickers.txt --mode tokio --port 9092
```
можно запускать с модами `tokio` и `thread`
port - номер порта для входящих TCP соединений

### quote-client
Пример команды
```shell
./target/debug/quote-client --server 127.0.0.1:9092 --port 25001 --tickers data/tickers_sub1.txt
```
server - полный адрес сервера (с портом)
port - номер порта для входящих UDP сообщений

## Зависимости