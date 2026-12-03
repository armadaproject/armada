package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/patrickmn/go-cache"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/auth/configuration"
	log "github.com/armadaproject/armada/internal/common/logging"
)

const KubernetesAuthServiceName = "KubernetesNative"

// invalidTokenMessage is what a caller is told when its token can't be checked. The reason, which can name a file
// on the server or the address of a cluster, goes to the server's log instead.
const invalidTokenMessage = "invalid token"

type TokenReviewer interface {
	ReviewToken(ctx context.Context, clusterUrl string, token string, ca []byte) (*authv1.TokenReview, error)
}

type KubernetesTokenReviewer struct{}

func (reviewer *KubernetesTokenReviewer) ReviewToken(ctx context.Context, clusterUrl string, token string, ca []byte) (*authv1.TokenReview, error) {
	config := &rest.Config{
		Host:            clusterUrl,
		BearerToken:     token,
		TLSClientConfig: rest.TLSClientConfig{CAData: ca},
	}
	clientSet, err := kubernetes.NewForConfig(config)
	if err != nil {
		return &authv1.TokenReview{}, err
	}

	tr := authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{
			Token: token,
		},
	}

	return clientSet.AuthenticationV1().TokenReviews().Create(ctx, &tr, metav1.CreateOptions{})
}

type KubernetesNativeAuthService struct {
	KidMappingFileLocation string
	TokenCache             *cache.Cache
	InvalidTokenExpiry     int64
	TokenReviewer          TokenReviewer
	Clock                  clock.Clock
}

func NewKubernetesNativeAuthService(config configuration.KubernetesAuthConfig) KubernetesNativeAuthService {
	cache := cache.New(5*time.Minute, 5*time.Minute)
	return KubernetesNativeAuthService{
		KidMappingFileLocation: config.KidMappingFileLocation,
		TokenCache:             cache,
		InvalidTokenExpiry:     config.InvalidTokenExpiry,
		TokenReviewer:          &KubernetesTokenReviewer{},
		Clock:                  clock.RealClock{},
	}
}

type CacheData struct {
	Name  string `json:"name"`
	Valid bool   `json:"valid"`
}

func (authService *KubernetesNativeAuthService) Authenticate(ctx context.Context, authHeader string) (Principal, error) {
	authHeaderSplits := strings.SplitN(authHeader, " ", 2)
	if len(authHeaderSplits) < 2 || authHeaderSplits[0] != "KubernetesAuth" {
		return nil, &armadaerrors.ErrMissingCredentials{
			AuthService: KubernetesAuthServiceName,
		}
	}

	token, ca, err := parseAuth(authHeaderSplits[1])
	if err != nil {
		return nil, &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
		}
	}

	// Get token time
	expirationTime, err := parseTime(token)
	if err != nil {
		log.WithError(err).Warn("Kubernetes token auth: could not read the token's expiry time")
		return nil, &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
			Message:     invalidTokenMessage,
		}
	}

	if authService.Clock.Now().After(expirationTime) {
		return nil, &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
			Message:     "invalid token, expired",
		}
	}

	// Check Cache
	data, found := authService.TokenCache.Get(token)
	if found {
		if cacheInfo, ok := data.(CacheData); ok {
			if cacheInfo.Valid {
				return NewStaticPrincipal(cacheInfo.Name, KubernetesAuthServiceName, []string{cacheInfo.Name}), nil
			} else {
				return nil, &armadaerrors.ErrInvalidCredentials{
					AuthService: KubernetesAuthServiceName,
					Message:     "token invalid",
				}
			}
		}
	}

	// Get URL from token KID
	url, err := authService.getClusterURL(token)
	if err != nil {
		log.WithError(err).Warn("Kubernetes token auth: could not find the cluster for the token's kid")
		return nil, &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
			Message:     invalidTokenMessage,
		}
	}

	// Make request to token review endpoint
	name, err := authService.reviewToken(ctx, url, token, []byte(ca))
	if err != nil {
		log.WithError(err).Warn("Kubernetes token auth: the token review failed")
		return nil, &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
			Message:     invalidTokenMessage,
		}
	}

	// Add to cache
	authService.TokenCache.Set(
		token,
		CacheData{
			Name:  name,
			Valid: true,
		},
		expirationTime.Sub(time.Now()))

	// Return very basic Principal
	return NewStaticPrincipal(name, KubernetesAuthServiceName, []string{name}), nil
}

func (authService *KubernetesNativeAuthService) getClusterURL(token string) (string, error) {
	header := strings.Split(token, ".")[0]
	decoded, err := base64.RawURLEncoding.DecodeString(header)
	if err != nil {
		return "", err
	}

	var unmarshalled struct {
		Kid string `json:"kid"`
	}

	if err := json.Unmarshal(decoded, &unmarshalled); err != nil {
		return "", err
	}

	if err = validateKid(unmarshalled.Kid); err != nil {
		return "", err
	}

	url, err := os.ReadFile(authService.KidMappingFileLocation + unmarshalled.Kid)
	if err != nil {
		return "", err
	}

	return string(url), nil
}

func (authService *KubernetesNativeAuthService) reviewToken(ctx context.Context, clusterUrl string, token string, ca []byte) (string, error) {
	result, err := authService.TokenReviewer.ReviewToken(ctx, clusterUrl, token, ca)
	if err != nil {
		// TODO(clif) Hard to tell if this should be internal auth error
		// or invalid creds still.
		return "", &armadaerrors.ErrInternalAuthServiceError{
			AuthService: KubernetesAuthServiceName,
			Message:     err.Error(),
		}
	}

	if !result.Status.Authenticated {
		authService.TokenCache.Set(token, CacheData{Valid: false}, time.Duration(authService.InvalidTokenExpiry))
		return "", &armadaerrors.ErrInvalidCredentials{
			AuthService: KubernetesAuthServiceName,
			Message:     "provided token was rejected by TokenReview",
		}
	}

	return result.Status.User.Username, nil
}

func parseAuth(auth string) (string, string, error) {
	jsonData, err := base64.RawURLEncoding.DecodeString(auth)
	if err != nil {
		return "", "", err
	}

	var uMbody struct {
		Token string `json:"token"`
		Ca    string `json:"ca"`
	}

	if err := json.Unmarshal(jsonData, &uMbody); err != nil {
		return "", "", err
	}

	ca, err := base64.RawURLEncoding.DecodeString(uMbody.Ca)
	if err != nil {
		return "", "", err
	}

	return uMbody.Token, string(ca), nil
}

func parseTime(token string) (time.Time, error) {
	splitToken := strings.Split(token, ".")
	if len(splitToken) != 3 {
		return time.Time{}, fmt.Errorf("provided JWT token was not of the correct form, should have 3 parts")
	}

	decoded, err := base64.RawURLEncoding.DecodeString(splitToken[1])
	if err != nil {
		return time.Time{}, err
	}
	var uMbody struct {
		Expiry int64 `json:"exp"`
	}

	if err := json.Unmarshal(decoded, &uMbody); err != nil {
		return time.Time{}, err
	}

	if uMbody.Expiry == 0 {
		return time.Time{}, fmt.Errorf("token expiry time not set")
	}

	time := time.Unix(uMbody.Expiry, 0)
	return time, nil
}

func validateKid(kid string) error {
	if kid == "" {
		return fmt.Errorf("kubernetes serviceaccount token KID must not be empty")
	}

	if strings.Contains(kid, "../") {
		return fmt.Errorf("kid appears to contain ../, this appears to be an attack")
	}

	return nil
}
