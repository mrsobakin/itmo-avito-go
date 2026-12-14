package domainerror_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/domainerror"
)

func TestStatus(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		code    codes.Code
		message string
	}{
		{name: "nil", err: nil, code: codes.OK},
		{
			name: "validation", err: fmt.Errorf("wrap: %w", &trip.ValidationError{Field: "price", Reason: "must be non-negative"}),
			code: codes.InvalidArgument, message: "price must be non-negative",
		},
		{name: "not found", err: fmt.Errorf("wrap: %w", trip.ErrTripNotFound), code: codes.NotFound, message: "trip not found"},
		{name: "completed", err: trip.ErrTripCompleted, code: codes.FailedPrecondition, message: "trip already completed"},
		{name: "driver busy", err: trip.ErrDriverBusy, code: codes.AlreadyExists, message: "driver already has an active trip"},
		{name: "canceled", err: fmt.Errorf("wrap: %w", context.Canceled), code: codes.Canceled},
		{name: "deadline", err: context.DeadlineExceeded, code: codes.DeadlineExceeded},
		{name: "internal", err: errors.New("pq: password=secret"), code: codes.Internal, message: "internal error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := domainerror.Status(tt.err)

			assert.Equal(t, tt.code, st.Code())
			if tt.message != "" {
				assert.Equal(t, tt.message, st.Message())
			}
		})
	}
}
