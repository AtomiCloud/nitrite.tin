package ktmb

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/rs/zerolog"
)

type Ktmb struct {
	ApiUrl    string
	AppUrl    string
	Signature string
	logger    *zerolog.Logger
	client    *http.Client
	warmDone  <-chan struct{}
}

// WarmStopped is closed once every warm-pool and DNS goroutine has exited (already
// closed when no pool was started). They exit when New's context is cancelled.
func (k Ktmb) WarmStopped() <-chan struct{} {
	if k.warmDone == nil {
		c := make(chan struct{})
		close(c)
		return c
	}
	return k.warmDone
}

// New builds the client. The warm pool and DNS refresh (when enabled) live exactly as
// long as ctx: pass the command's context so they stop when termination begins.
func New(ctx context.Context, apiUrl, appUrl string, ktmbSignature string, logger *zerolog.Logger, proxy *string, warm WarmConfig) Ktmb {

	var p *string
	if proxy != nil {
		p = proxy
		if *p == "" {
			p = nil
		}
	} else {
		p = nil
	}

	// DNS cache + warmer only when a warm pool is requested (e.g. the reserver);
	// otherwise behave as a plain pooled client.
	var dc *dnsCache
	if warm.PoolSize > 0 {
		dc = newDNSCache(logger)
	}
	client := newHTTPClient(p, dc, warm.PoolSize)
	var warmDone <-chan struct{}
	if warm.PoolSize > 0 {
		warmDone = startWarmPool(ctx, client, dc, apiUrl, appUrl, warm, logger)
	}

	return Ktmb{
		ApiUrl:    apiUrl,
		AppUrl:    appUrl,
		Signature: ktmbSignature,
		logger:    logger,
		client:    client,
		warmDone:  warmDone,
	}
}

var apiHost = map[string]string{
	"Host": "shuttleonline-api.ktmb.com.my",
}

var appHost = map[string]string{
	"Host": "online-api.ktmb.com.my",
}

func (k *Ktmb) NewApi() HttpConfig {
	return HttpConfig{
		Url: k.ApiUrl,
		Header: map[string]string{
			"Content-Type":     "application/json",
			"requestSignature": k.Signature,
		},
		logger: k.logger,
		client: k.client,
	}
}

func (k *Ktmb) NewApp() HttpConfig {
	return HttpConfig{
		Url: k.AppUrl,
		Header: map[string]string{
			"Content-Type":     "application/json",
			"requestSignature": k.Signature,
		},
		logger: k.logger,
		client: k.client,
	}
}

func (k *Ktmb) LoginContext(ctx context.Context, email string, password string) (GenericRes[LoginRes], error) {
	client := NewHttp[LoginReq, GenericRes[LoginRes]](k.NewApi())
	req := LoginReq{
		Email:    email,
		Password: password,
	}
	r, err := client.SendWithContext(ctx, "POST", "v1/account/EmailLogin", req)
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to login")
		return GenericRes[LoginRes]{}, err
	}
	return r, nil
}

// Logout releases the KTMB session tied to userData.
// POST online-api.ktmb.com.my/v1/account/Logout → {"status":true,"messages":[]}.
// Always call after a manual poll/booking flow to free the single-session lock
// (KTMB allows only one active session per account).
func (k *Ktmb) LogoutContext(ctx context.Context, userData string) (GenericRes[*interface{}], error) {
	client := NewHttp[string, GenericRes[*interface{}]](k.NewApi())
	r, err := client.SendContext(ctx, "POST", "v1/account/Logout", map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to logout")
		return GenericRes[*interface{}]{}, err
	}
	return r, nil
}

func (k *Ktmb) StationsAllContext(ctx context.Context, userData string) (GenericRes[StationsAllRes], error) {
	client := NewHttp[string, GenericRes[StationsAllRes]](k.NewApp())
	r, err := client.SendContext(ctx, "POST", "/v1/shuttletrip/Station", apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to get all stations")
		return GenericRes[StationsAllRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) SearchStationsContext(ctx context.Context, userData, fromStationId, fromStationData, toStationId, toStationData, onwardDate string, passengerCount int64) (GenericRes[SearchStationsRes], error) {
	client := NewHttp[SearchReq, GenericRes[SearchStationsRes]](k.NewApp())
	req := SearchReq{
		FromStationData: fromStationData,
		FromStationID:   fromStationId,
		OnwardDate:      onwardDate,
		PassengerCount:  passengerCount,
		ToStationData:   toStationData,
		ToStationID:     toStationId,
	}
	r, err := client.SendWithContext(ctx, "POST", "/v1/shuttletrip/Search", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to get search stations")
		return GenericRes[SearchStationsRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) TripContext(ctx context.Context, userData, departDate, searchData string) (GenericRes[TripAllRes], error) {
	client := NewHttp[TripReq, GenericRes[TripAllRes]](k.NewApp())
	req := TripReq{
		BookingTripSequenceNo: 1,
		DepartDate:            departDate,
		SearchData:            searchData,
	}
	r, err := client.SendWithContext(ctx, "POST", "/v1/shuttletrip/Trip", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to fetch trips")
		return GenericRes[TripAllRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) ReserveContext(ctx context.Context, userData, appInformation, searchData, tripData string) (GenericRes[ReserveRes], error) {
	client := NewHttp[ReserveReq, GenericRes[ReserveRes]](k.NewApp())
	req := ReserveReq{
		AppInformation: appInformation,
		SearchData:     searchData,
		Trips: []Trip{
			{
				TripData: tripData,
			},
		},
	}
	r, err := client.SendWithContext(ctx, "POST", "/v1/shuttletrip/Reserve", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to reserve")
		return GenericRes[ReserveRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) BookStartContext(ctx context.Context, userData, bookingData string) (GenericRes[BookStartRes], error) {
	client := NewHttp[BookStartReq, GenericRes[BookStartRes]](k.NewApp())

	req := BookStartReq{
		BookingData: bookingData,
	}

	r, err := client.SendWithContext(ctx, "POST", "/v1/bookshuttle/GetBookingForUpdate", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to book start")
		return GenericRes[BookStartRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) SetPassengerContext(ctx context.Context, userData, bookingData string, passengers []PassengerReq) (GenericRes[SetPassengerRes], error) {
	client := NewHttp[SetPassengerReq, GenericRes[SetPassengerRes]](k.NewApp())

	req := SetPassengerReq{
		BookingData: bookingData,
		Passengers:  passengers,
	}

	r, err := client.SendWithContext(ctx, "POST", "/v1/bookshuttle/UpdatePassenger", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to set passenger")
		return GenericRes[SetPassengerRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) PayContext(ctx context.Context, userData, bookingData, method string, amount float32) (GenericRes[PaymentRes], error) {
	return k.pay(ctx, userData, bookingData, method, amount, false)
}

// PayContextStrict is PayContext that never follows a redirect (a 307/308 would replay the money
// POST at another URL): a 3xx is an error and the outcome is treated as uncertain. Used for
// multi-slot / party (feature) rows only; ordinary rows keep PayContext byte for byte.
func (k *Ktmb) PayContextStrict(ctx context.Context, userData, bookingData, method string, amount float32) (GenericRes[PaymentRes], error) {
	return k.pay(ctx, userData, bookingData, method, amount, true)
}

func (k *Ktmb) pay(ctx context.Context, userData, bookingData, method string, amount float32, strict bool) (GenericRes[PaymentRes], error) {
	client := NewHttp[PayReq, GenericRes[PaymentRes]](k.NewApp())
	if strict {
		client = client.WithoutRedirects()
	}

	req := PayReq{
		BookingData:    bookingData,
		DiscountAmount: 0,
		EWalletAmount:  0,
		PaymentAmount:  amount,
		PaymentMethod:  method,
		TotalAmount:    amount,
	}

	r, err := client.SendWithContext(ctx, "POST", "/v1/bookshuttle/UpdatePayment", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to pay")
		return GenericRes[PaymentRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) CompleteContext(ctx context.Context, userData, bookingData string) (GenericRes[CompleteRes], error) {
	client := NewHttp[CompleteReq, GenericRes[CompleteRes]](k.NewApp())

	req := CompleteReq{
		BookingData: bookingData,
	}

	r, err := client.SendWithContext(ctx, "POST", "/v1/bookshuttle/Summary", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to complete")
		return GenericRes[CompleteRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) PrintTicketContext(ctx context.Context, userData, bookingNo, ticketNo string) ([]byte, error) {
	client := NewHttp[PrintTicketReq, string](k.NewApi())

	req := PrintTicketReq{
		BookingNo: bookingNo,
		Tickets: []PrintTicketTicketReq{
			{
				TicketNo: ticketNo,
			},
		},
	}
	r, err := client.BinarySendWithContext(ctx, "POST", "/v1/booking/PrintTicketPdf", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to print ticket")
		return r, err
	}
	return r, nil
}

func (k *Ktmb) CancelContext(ctx context.Context, userData, bookingData string) (GenericRes[*interface{}], error) {
	client := NewHttp[CancelReserveReq, GenericRes[*interface{}]](k.NewApp())

	req := CancelReserveReq{
		BookingData: bookingData,
	}
	r, err := client.SendWithContext(ctx, "POST", "/v1/bookshuttle/Cancel", req, apiHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to print ticket")
		return GenericRes[*interface{}]{}, err
	}
	return r, nil
}

func (k *Ktmb) GetTicketContext(ctx context.Context, userData, bookingNo, ticketNo string) (GenericRes[GetTicketRes], error) {
	client := NewHttp[GetTicketReq, GenericRes[GetTicketRes]](k.NewApi())

	req := GetTicketReq{
		BookingNo: bookingNo,
		Tickets: []GetTicketTicketReq{
			{
				TicketNo: ticketNo,
			},
		},
	}
	r, err := client.SendWithContext(ctx, "POST", "v1/booking/PrintTicket", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to print ticket")
		return GenericRes[GetTicketRes]{}, err
	}
	return r, nil
}

// GetTicketRaw preserves KTMB fields that have not yet been modeled. It is
// used by the refund backfill probe to inspect already-refunded tickets without
// silently discarding potential refund metadata during JSON decoding.
func (k *Ktmb) GetTicketRawContext(ctx context.Context, userData, bookingNo, ticketNo string) (GenericRes[json.RawMessage], error) {
	client := NewHttp[GetTicketReq, GenericRes[json.RawMessage]](k.NewApi())
	req := GetTicketReq{
		BookingNo: bookingNo,
		Tickets: []GetTicketTicketReq{{
			TicketNo: ticketNo,
		}},
	}
	r, err := client.SendWithContext(ctx, "POST", "v1/booking/PrintTicket", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to get raw ticket response")
		return GenericRes[json.RawMessage]{}, err
	}
	return r, nil
}

func (k *Ktmb) RefundTicketContext(ctx context.Context, userData, password, bookingData, ticketData string) (GenericRes[*interface{}], error) {

	client := NewHttp[RefundTicketReq, GenericRes[*interface{}]](k.NewApi())

	req := RefundTicketReq{
		BookingData:    bookingData,
		RefundPassword: password,
		Tickets: []RefundTicketTicketReq{
			{
				TicketData: ticketData,
			},
		},
	}

	r, err := client.SendWithContext(ctx, "POST", "v1/booking/RefundTicket", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to print ticket")
		return GenericRes[*interface{}]{}, err
	}
	return r, nil
}

func (k *Ktmb) ListTicketContext(ctx context.Context, userData string, page int64) (GenericRes[TicketListRes], error) {
	client := NewHttp[TicketListReq, GenericRes[TicketListRes]](k.NewApi())

	req := TicketListReq{
		Page: page,
	}
	r, err := client.SendWithContext(ctx, "POST", "v1/booking/UpcomingShuttleList", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to list ticket")
		return GenericRes[TicketListRes]{}, err
	}
	return r, nil
}

func (k *Ktmb) GetRefundPolicyContext(ctx context.Context, userData, bookingData, ticketData string) (GenericRes[RefundPolicyRes], error) {
	client := NewHttp[RefundPolicyReq, GenericRes[RefundPolicyRes]](k.NewApi())

	req := RefundPolicyReq{
		BookingData: bookingData,
		Tickets:     []RefundPolicyTicketReq{{TicketData: ticketData}},
	}
	r, err := client.SendWithContext(ctx, "POST", "v1/booking/GetRefundTicketPolicy", req, appHost, map[string]string{
		"userData": userData,
	})
	if err != nil {
		k.logger.Error().Err(err).Msg("Failed to refund ticket policy")
		return GenericRes[RefundPolicyRes]{}, err
	}
	return r, nil
}
