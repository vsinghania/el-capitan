package dispatch

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const reservationDuration = 30 * time.Second

type Service struct {
	repository IPublicationRepository
	newID      func() string
}

func NewService(repository IPublicationRepository, newID func() string) (*Service, error) {
	if repository == nil || newID == nil {
		return nil, errors.New("dispatch requires a repository and reservation ID generator")
	}
	return &Service{repository: repository, newID: newID}, nil
}

func (service *Service) Types(ctx context.Context) ([]string, error) {
	return service.repository.Types(ctx)
}

func (service *Service) Reserve(ctx context.Context) (*Publication, error) {
	publication, err := service.repository.Reserve(ctx, service.newID(), reservationDuration)
	if err != nil {
		return nil, fmt.Errorf("reserve dispatch: %w", err)
	}
	return publication, nil
}

func (service *Service) Confirm(ctx context.Context, publication Publication) error {
	if err := service.repository.Confirm(ctx, publication); err != nil {
		return fmt.Errorf("record dispatch confirmation: %w", err)
	}
	return nil
}
