use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::Arc,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key {
    pub id: TypeId,
    pub name: &'static str,
}

pub fn key<T: 'static>() -> Key {
    Key {
        id: TypeId::of::<T>(),
        name: std::any::type_name::<T>(),
    }
}

impl Key {
    pub fn named<T: 'static>(name: &'static str) -> Key {
        Key {
            id: TypeId::of::<T>(),
            name,
        }
    }
}

#[derive(Clone, Default)]
pub struct Cx {
    items: HashMap<Key, Arc<dyn Any + Send + Sync>>,
}

impl Cx {
    pub fn put<T: Any + Send + Sync>(&mut self, v: T) {
        self.items.insert(key::<T>(), Arc::new(v));
    }

    pub fn get<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.items.get(&key::<T>())?.downcast_ref::<T>()
    }

    pub fn put_named<T: Any + Send + Sync>(&mut self, name: &'static str, v: T) {
        self.items.insert(Key::named::<T>(name), Arc::new(v));
    }

    pub fn get_named<T: Any + Send + Sync>(&self, name: &'static str) -> Option<&T> {
        self.items.get(&Key::named::<T>(name))?.downcast_ref::<T>()
    }
}
