package eventbus

import (
	"errors"
	"fmt"
	"strings"
)

// ---------------- sentinel errors ----------------

var (
	ErrListenerExists    = errors.New("listener already exists")  // Такой слушатель уже зарегистрирован
	ErrUnbufferedChannel = errors.New("unbuffered channel")       // Не буферизированный канал
	ErrBufferTooSmall    = errors.New("buffer channel too small") // Размер буфера слишком маленький
	ErrChannelOverflowed = errors.New("channel is overflowed")    // Буфер событий переполнен
)

// ---------------- typed errors ----------------
// ---------------- HandlerError ----------------

// HandlerError описывает ошибку, связанную с конкретным слушателем событий.
//
// Типичный сценарии - переполнение буфера событий слушателя.
//
// Разворачивается до ошибки в Cause.
// Быстрая проверка: errors.Is(err, eventbus.ErrChannelOverflowed).
type HandlerError struct {
	msg string

	Name  string // Name обязательно: содержит имя слушателя.
	Cause error  // Cause обязательно: содержит исходную причину проблемы.
}

func (e *HandlerError) Error() string {
	return e.msg
}

func (e *HandlerError) Unwrap() error {
	return e.Cause // Для errors.Is(err, ErrChannelOverflowed)
}

func newHandlerError(name string, cause error) *HandlerError {
	var sb strings.Builder
	sb.Grow(64)

	// Имя слушателя
	_, _ = fmt.Fprintf(&sb, "handler `%s` failed", name)

	// Причина
	if cause != nil {
		_, _ = fmt.Fprintf(&sb, ": %s", cause.Error())
	}

	return &HandlerError{
		msg: sb.String(),

		Name:  name,
		Cause: cause,
	}
}

// ---------------- EmitError ----------------

// EmitError описывает ошибку рассылки события.
//
// Может содержать несколько ошибок слушателей (HandlerError).
//
// Разворачивается до ошибки в Cause или если не указана, до HandlerError.Cause.
// Быстрая проверка: errors.Is(err, eventbus.ErrChannelOverflowed).
type EmitError struct {
	msg string

	EmitterName string          // EmitterName опционально: содержит имя диспатчера.
	Event       any             // Event опционально: содержит ссылку на исходное событие.
	Cause       error           // Cause опционально: содержит ссылку на исходную ошибку, если есть.
	HandlerErrs []*HandlerError // HandlerErrs содержит список ошибок от слушателей.
}

func (e *EmitError) Error() string {
	return e.msg
}

func (e *EmitError) Unwrap() error {
	// Возвращаем первую ошибку для совместимости с errors.Is
	if e.Cause != nil {
		return e.Cause
	}
	if len(e.HandlerErrs) > 0 {
		return e.HandlerErrs[0]
	}
	return nil
}

// Errors возвращает список всех ошибок (для реализации интерфейса)
func (e *EmitError) Errors() []error {
	errs := make([]error, 0, len(e.HandlerErrs)+1)
	if e.Cause != nil {
		errs = append(errs, e.Cause)
	}
	for _, handlerErr := range e.HandlerErrs {
		errs = append(errs, handlerErr)
	}
	return errs
}

func newEmitError(emitterName string, event any, cause error, errs []*HandlerError) *EmitError {
	var sb strings.Builder
	sb.Grow(64)

	sb.WriteString("emit error")

	// Имя диспатчера
	var has bool
	if emitterName != "" {
		_, _ = fmt.Fprintf(&sb, " in `%s`", emitterName)
		has = true
	}

	// Событие
	if event != nil {
		if has {
			_, _ = fmt.Fprintf(&sb, ", event `%#v`", event)
		} else {
			_, _ = fmt.Fprintf(&sb, " for event `%#v`", event)
		}
	}

	// Основная причина
	if cause != nil {
		_, _ = fmt.Fprintf(&sb, ": %s", cause.Error())
	}

	// Добавляем информацию о количестве ошибок слушателей
	if len(errs) > 0 {
		_, _ = fmt.Fprintf(&sb, " [%d handler errors]: (", len(errs))
		for i, err := range errs {
			if i > 0 {
				_, _ = fmt.Fprint(&sb, "; ")
			}
			_, _ = fmt.Fprint(&sb, err.Error())
		}
		_, _ = fmt.Fprint(&sb, ")")
	}

	return &EmitError{
		msg: sb.String(),

		EmitterName: emitterName,
		Event:       event,
		Cause:       cause,
		HandlerErrs: errs,
	}
}
