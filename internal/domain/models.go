package domain

type Artifact struct {
	ID        string
	StorageID string
	Checksum  string
}

// Session is a login on one branch of Infrahub.
type Session struct {
	APIURL string
	Branch string
	Token  string
}

// Node is an Infrahub node with the attributes that were asked for.
type Node struct {
	ID         string
	Attributes map[string]Attribute
	// Err is set when Infrahub could not look up the node.
	Err error
}

// Attribute is the value of an attribute as a text, and the GraphQL type of the attribute.
// The value is empty when the attribute has none.
type Attribute struct {
	Type  string
	Value string
}

// NodeUpdate changes attributes of one Infrahub node.
type NodeUpdate struct {
	ID     string
	Values map[string]any
}
