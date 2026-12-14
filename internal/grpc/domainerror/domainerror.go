package domainerror

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
)

type mapping struct {
	err  error
	code codes.Code
}

var mappings = []mapping{
	{trip.ErrTripNotFound, codes.NotFound},
	{trip.ErrTripCompleted, codes.FailedPrecondition},
	{trip.ErrDriverBusy, codes.AlreadyExists},
}

func Status(err error) *status.Status {
	if err == nil {
		return nil
	}

	if validationErr, ok := errors.AsType[*trip.ValidationError](err); ok {
		return status.New(codes.InvalidArgument, validationErr.Error())
	}

	for _, m := range mappings {
		if errors.Is(err, m.err) {
			return status.New(m.code, m.err.Error())
		}
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err)
	}

	return status.New(codes.Internal, "internal error")
}
