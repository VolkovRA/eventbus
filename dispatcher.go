package eventbus

import (
	"fmt"
	"sync"
)

// OverflowStrategy стратегия действий при переполнении канала подписчика.
type OverflowStrategy uint

const (
	// Error - возвращает ошибку слушателя и отбрасывает событие. (По умолчанию)
	//
	// Цикл рассылки события всем остальным слушателям не прерывается, но для
	// каждого переполненного слушателя будет создана отдельная HandlerError.
	Error OverflowStrategy = iota

	// Drop - игнорирование события без каких либо других действий.
	Drop

	// Shift - удаляет из канала одно сообщение, что бы поместить новое.
	//
	// Обратите внимание, если ваш канал будет иметь буфер всего в 1 событие и
	// будет заполнен на момент отправки нового, то существует микро-момент,
	// когда канал будет пуст! Это связано с тем, что при переполнении канала
	// Dispatcher удаляет одно лишнее событие, что бы поместить новое.
	// Для избежания Race Condition диспетчер требует для этой стратегии канал
	// с ёмкостью не менее 2 событий.
	//
	// Используйте этот режим, только если вам нужно передавать в событиях
	// актуальные данные. Если вам нужен только "сигнал" о событии, надёжнее
	// будет использовать стратегию Drop.
	Shift

	// Panic - вызывает панику в случае переполнения слушателя.
	//
	// Цикл рассылки немедленно прерывается, может быть полезно для отладки.
	// Паника содержит имя диспетчера, имя слушателя и само событие.
	Panic
)

// Dispatcher реализует систему для рассылки событий между параллельными горутинами. 📨
//
// Все вызовы методов диспетчера потоко-безопасны и защищены мьютексом.
// В дженерик тип следует передать тип события, которое будет отправляться всем
// зарегистрированным слушателям.
//
// Обратите внимание, по задумке один Dispatcher должен использоваться только для
// одного типа события (TEvent). Если вам нужно слать и другой тип, просто создайте
// ещё один Dispatcher с вторым типом события. Такой подход крайне удобен, надёжен
// и прост.
type Dispatcher[TEvent any] struct {
	mu   sync.Mutex
	name string
	list map[string]*dHandler[TEvent]
}

// NewDispatcher создаёт новый диспетчер.
//
// Параметры
//   - name - не уникальное имя этого диспетчера для отладки.
func NewDispatcher[TEvent any](name string) *Dispatcher[TEvent] {
	return &Dispatcher[TEvent]{
		name: name,
		list: make(map[string]*dHandler[TEvent]),
	}
}

// Emit выполняет рассылку события всем подписчикам.
//
// Вызов ничего не делает, если список подписчиков пуст.
// Возвращает EmitError в случае переполнения буферов подписчиков, не
// блокируя весь цикл рассылки.
func (d *Dispatcher[TEvent]) Emit(event TEvent) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	var errs []*HandlerError
	for name, handler := range d.list {
		select {
		case handler.ch <- event:
		default:

			// Обрабатываем переполнение буфера слушателя
			switch handler.strategy {
			case Error:
				errs = append(errs, newHandlerError(name, ErrChannelOverflowed))

			case Drop:
				// do nothing

			case Shift: // Освобождаем место от старого события
				select {
				case <-handler.ch:
				default:
					// На случай гонки, если слушатель успел "вытащить" событие
				}

				// Теперь точно есть место (size >= 2 по контракту)
				handler.ch <- event

			case Panic:
				panic(fmt.Sprintf("listener buffer overflow in dispatcher=`%s`, listener=`%s`, event=`%#v`",
					d.name, name, event,
				))

			default: // (по умолчанию)
				errs = append(errs, newHandlerError(name, ErrChannelOverflowed))
			}
		}

		// Удаляем разовые слушатели
		if handler.once {
			close(handler.ch)
			delete(d.list, name)
		}
	}

	if len(errs) > 0 {
		return newEmitError(d.name, event, nil, errs)
	}

	return nil
}

// On выполняет подписку для получения событий.
//
// Возвращаемый канал должен использоваться для чтения событий, он не должен
// закрываться.
//
// Параметры:
//   - name - ваше уникальное имя слушателя. Оно полезно для возможности
//     отписки в будущем, а так-же используется в целях диагностики и отладки
//     переполнения буфера канала. Это имя должно быть уникальным в рамках
//     одного Dispatcher, что бы заставить вас следить за удалением ненужных
//     слушателей.
//   - size - размер буфера для вашего канала слушателя, он должен быть больше 0.
//     Конкретный размер буфера вы выбираете сами, исходя из ваших возможностей
//     по частоте и скорости обработки вами событий.
//   - strategy - применяемые действия к вашему подписчику, если при рассылке
//     события его канал переполнен и не может принять новое событие.
//
// Возвращаемые ошибки
//   - ErrListenerExists - слушатель с таким именем уже зарегистрирован.
//   - ErrUnbufferedChannel - канал должен быть буферизированным.
//   - ErrBufferTooSmall - размер буфера слишком маленький (При использовании стратегии Shift и size < 2)
func (d *Dispatcher[TEvent]) On(name string, size int, strategy OverflowStrategy) (ch <-chan TEvent, err error) {
	return d.add(name, size, strategy, false)
}

// Once выполняет разовую подписку на событие.
//
// Слушатель автоматически удаляется, когда поступает первое событие.
// В остальном этот метод не отличается от On.
func (d *Dispatcher[TEvent]) Once(name string, size int, strategy OverflowStrategy) (ch <-chan TEvent, err error) {
	return d.add(name, size, strategy, true)
}

// Has проверяет наличие указанного слушателя.
func (d *Dispatcher[TEvent]) Has(name string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	_, ok := d.list[name]
	return ok
}

// Off отписывает указанного слушателя от событий этого диспетчера.
//
// Так же закрывает ранее созданный канал слушателя.
// Вызов ничего не делает, если указанного слушателя нет в списке.
func (d *Dispatcher[TEvent]) Off(name string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	handler, ok := d.list[name]
	if !ok {
		return
	}
	close(handler.ch)
	delete(d.list, name)
}

// CleanOf очищает переданный канал от всех событий.
//
// Вспомогательный метод для слушателей, чтоб не писать его реализацию по сто раз.
// Полезно для слушателей, которые хотят обработать все однотипные события за раз.
//
// Этот вызов никак не влияет на текущий Dispatcher и не блокирует его, просто
// нужно было где-то разместить эту утилиту.
func (d *Dispatcher[TEvent]) CleanOf(ch <-chan TEvent) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func (d *Dispatcher[TEvent]) add(name string, size int, strategy OverflowStrategy, once bool) (ch <-chan TEvent, err error) {
	if strategy == Shift && size < 2 {
		return nil, ErrBufferTooSmall
	}
	if size < 1 {
		return nil, ErrUnbufferedChannel
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	// Проверка на уникальность
	if _, ok := d.list[name]; ok {
		return nil, ErrListenerExists
	}

	// Регистрируем
	var handler = &dHandler[TEvent]{
		ch:       make(chan TEvent, size),
		strategy: strategy,
		once:     once,
	}
	d.list[name] = handler

	return handler.ch, nil
}

type dHandler[TEvent any] struct {
	ch       chan TEvent      // Канал для уведомлений
	strategy OverflowStrategy // Действия при переполнении
	once     bool             // Разовое срабатывание
}
