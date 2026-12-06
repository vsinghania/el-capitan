package dispatch

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const reservationDuration = 30 * time.Second

type Service struct {
	publicationRepository IPublicationRepository
	newReservationID      func() string
}

func NewService(publicationRepository IPublicationRepository, newReservationID func() string) (*Service, error) {
	if publicationRepository == nil || newReservationID == nil {
		return nil, errors.New("dispatch requires a repository and reservation ID generator")
	}
	return &Service{publicationRepository: publicationRepository, newReservationID: newReservationID}, nil
}

func (dispatchService *Service) ListRegisteredTaskTypes(ctx context.Context) ([]string, error) {
	return dispatchService.publicationRepository.ListRegisteredTaskTypes(ctx)
}

func (dispatchService *Service) ReserveNextPublication(ctx context.Context) (*Publication, error) {
	publication, err := dispatchService.publicationRepository.ReserveNextPublication(ctx, dispatchService.newReservationID(), reservationDuration)
	if err != nil {
		return nil, fmt.Errorf("reserve dispatch: %w", err)
	}
	return publication, nil
}

func (dispatchService *Service) MarkPublished(ctx context.Context, publication Publication) error {
	if err := dispatchService.publicationRepository.MarkPublished(ctx, publication); err != nil {
		return fmt.Errorf("record dispatch confirmation: %w", err)
	}
	return nil
}
