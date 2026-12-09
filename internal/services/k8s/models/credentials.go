package k8smodels

import "time"

// Credentials is the ExecCredential payload returned to kubectl clients.
type Credentials struct {
	Kind       string  `json:"kind" description:"Kind of the object, should be ExecCredential"`
	ApiVersion string  `json:"apiVersion" description:"API version of the object, should be client.authentication.k8s.io/v1beta1"`
	Status     *Status `json:"status,omitempty" description:"Status of the credentials, contains the token to use for authentication"`
}

// Status carries the short-lived Kubernetes bearer token.
type Status struct {
	Token               string    `json:"token" description:"The token to use for authentication"`
	ExpirationTimestamp time.Time `json:"expirationTimestamp" description:"The expiration timestamp of the token, if available"`
}
