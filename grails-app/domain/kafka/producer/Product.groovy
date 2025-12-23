package kafka.producer

class Product {

    Long id
    Long version
    BigDecimal price
    String name
    String description
    String sku

    static constraints = {
        name nullable: false, blank: false
        description nullable: true
        sku nullable: false, blank: false, unique: true
        price nullable: false, min: 0.0
    }

    static mapping = {
        table 'product'
        version true
        id generator: 'identity'
    }
}
